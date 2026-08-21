package cluster

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/internal/safe"
	"github.com/adventures-team/go-iprotoconn/metrics"
)

// ErrWaitTimeout reports a timeout waiting for an available connection.
var ErrWaitTimeout = errors.New("iproto: timed out waiting for a connection")

// Server is a single remote endpoint: one stream
// connection, reference-counted and deduplicated process-wide by
// address.
type Server struct {
	addr string
	deps *Deps // first acquirer's dependencies win (see registry)

	dials     metrics.Counter
	dialErrs  metrics.Counter
	waitErrs  metrics.Counter
	lastErrNS int64 // guarded by mu; unix nanos of the last error

	mu        sync.Mutex
	refs      int
	cn        *conn.Conn
	dialing   chan struct{} // non-nil while a dial is in flight
	groups    []*group      // memberships, for move-to-tail on error
	redialing bool
	disabled  bool
}

// Addr returns the server's host:port (or Unix socket path).
func (s *Server) Addr() string { return s.addr }

// registry deduplicates servers by address across the entire process.
var registry = struct {
	mu sync.Mutex
	m  map[string]*Server
}{m: make(map[string]*Server)}

func acquire(addr string, deps *Deps) *Server {
	registry.mu.Lock()
	defer registry.mu.Unlock()

	if s, ok := registry.m[addr]; ok {
		s.mu.Lock()
		s.refs++
		s.mu.Unlock()

		return s
	}

	srv := metrics.L("server", addr)
	s := &Server{
		addr:     addr,
		deps:     deps,
		refs:     1,
		dials:    deps.Metrics.Counter("iproto_dials_total", metrics.Labels{srv}),
		dialErrs: deps.Metrics.Counter("iproto_dial_errors_total", metrics.Labels{srv}),
		waitErrs: deps.Metrics.Counter("iproto_wait_errors_total", metrics.Labels{srv}),
	}
	registry.m[addr] = s

	return s
}

func (s *Server) release() {
	s.mu.Lock()
	s.refs--
	last := s.refs == 0

	cn := s.cn
	if last {
		s.cn = nil
	}
	s.mu.Unlock()

	if !last {
		return
	}

	registry.mu.Lock()
	if registry.m[s.addr] == s {
		delete(registry.m, s.addr)
	}
	registry.mu.Unlock()

	if cn != nil {
		go func() {
			defer safe.Recover(s.deps.Logger, "released server shutdown", func(any) { cn.Drop(nil) })

			ctx, cancel := context.WithTimeout(context.Background(),
				s.deps.ConnConfig.GetShutdownTimeout()+time.Second)
			defer cancel()

			_ = cn.Shutdown(ctx)
		}()
	}
}

func (s *Server) addGroup(g *group) {
	s.mu.Lock()
	s.groups = append(s.groups, g)
	s.mu.Unlock()
}

func (s *Server) removeGroup(g *group) {
	s.mu.Lock()
	for i, have := range s.groups {
		if have == g {
			s.groups = append(s.groups[:i], s.groups[i+1:]...)
			break
		}
	}
	s.mu.Unlock()
}

// MarkError records an error against the server: freeze timestamp plus
// move-to-tail in every priority group it belongs to.
func (s *Server) MarkError() {
	s.mu.Lock()
	s.lastErrNS = time.Now().UnixNano()
	groups := make([]*group, len(s.groups))
	copy(groups, s.groups)
	s.mu.Unlock()

	for _, g := range groups {
		g.moveToTail(s)
	}
}

// Frozen reports whether the server is inside its freeze window.
func (s *Server) Frozen(freeze time.Duration) bool {
	if freeze <= 0 {
		return false
	}

	s.mu.Lock()
	last := s.lastErrNS
	s.mu.Unlock()

	return last != 0 && time.Since(time.Unix(0, last)) < freeze
}

// ConnState is a server's instantaneous connection state: the
// introspection counterpart of the demand-dial lifecycle.
type ConnState uint8

const (
	// StateNotConnected — never connected; a previously failed dial
	// also shows as NotConnected (typically with Frozen set).
	StateNotConnected ConnState = iota
	// StateConnecting — a dial is in flight.
	StateConnecting
	// StateConnected — a live connection exists.
	StateConnected
	// StateClosed — the connection existed and is gone; the next use
	// demand-dials.
	StateClosed
)

// String returns the state name as exposed to health endpoints.
func (cs ConnState) String() string {
	switch cs {
	case StateNotConnected:
		return "not_connected"
	case StateConnecting:
		return "connecting"
	case StateConnected:
		return "connected"
	case StateClosed:
		return "closed"
	default:
		return "unknown"
	}
}

// connState derives the instantaneous state; never dials.
func (s *Server) connState() ConnState {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch {
	case s.dialing != nil:
		return StateConnecting
	case s.cn == nil:
		return StateNotConnected
	case s.cn.IsClosed():
		return StateClosed
	default:
		return StateConnected
	}
}

// selectable reports whether selection may return this server: it is
// referenced and not administratively disabled. Servers without a
// connection stay selectable — selection triggers a demand dial.
func (s *Server) selectable() bool {
	s.mu.Lock()
	defer s.mu.Unlock()

	return !s.disabled && s.refs > 0
}

// SetDisabled temporarily removes the server from selection without
// closing its connection.
func (s *Server) SetDisabled(v bool) {
	s.mu.Lock()
	s.disabled = v
	s.mu.Unlock()
}

func network(addr string) string {
	if strings.ContainsRune(addr, '/') {
		return "unix"
	}

	return "tcp"
}

// Conn returns the server's live connection, dialing on demand.
// Concurrent callers share one dial; with fail-on-cutoff disabled they
// wait up to the connection wait timeout.
func (s *Server) Conn(ctx context.Context) (*conn.Conn, error) {
	cfg := s.deps.Config

	var (
		waitDeadline <-chan time.Time
		waitTimer    *time.Timer
	)

	defer func() {
		if waitTimer != nil {
			waitTimer.Stop()
		}
	}()

	for {
		s.mu.Lock()
		if s.cn != nil && !s.cn.IsClosed() {
			cn := s.cn
			s.mu.Unlock()

			return cn, nil
		}

		if s.dialing == nil {
			ch := make(chan struct{})
			s.dialing = ch
			s.mu.Unlock()

			cn, err := s.dial(ctx)

			s.mu.Lock()
			if err == nil {
				s.cn = cn
				s.watchClose(cn)
			}

			s.dialing = nil
			s.mu.Unlock()
			close(ch)

			if err != nil {
				s.MarkError()
				return nil, err
			}

			return cn, nil
		}

		ch := s.dialing
		s.mu.Unlock()

		if cfg != nil && cfg.GetFailOnCutoff() {
			return nil, fmt.Errorf("%w: %s (fail-fast)", ErrWaitTimeout, s.addr)
		}

		if waitDeadline == nil {
			wait := time.Second
			if cfg != nil {
				wait = cfg.GetConnectionWaitTimeout()
			}

			waitTimer = time.NewTimer(wait) // stopped by the function-level defer
			waitDeadline = waitTimer.C
		}

		select {
		case <-ch:
		case <-waitDeadline:
			s.waitErrs.Inc()
			return nil, fmt.Errorf("%w: %s", ErrWaitTimeout, s.addr)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
}

func (s *Server) dial(ctx context.Context) (*conn.Conn, error) {
	s.dials.Inc()

	dctx, cancel := context.WithTimeout(ctx, s.deps.ConnConfig.GetConnectTimeout())
	defer cancel()

	nc, err := s.deps.Dialer.DialContext(dctx, network(s.addr), s.addr)
	if err != nil {
		s.dialErrs.Inc()
		return nil, fmt.Errorf("iproto: dial %s: %w", s.addr, err)
	}

	return conn.New(nc, conn.Options{
		Config:  s.deps.ConnConfig,
		Metrics: s.deps.Metrics,
		Logger:  s.deps.Logger,
		Pool:    s.deps.Pool,
		Inbound: s.deps.Inbound,
		Role:    conn.RoleDialer,
	}), nil
}

// watchClose starts background redial when the connection drops.
// Called under s.mu.
func (s *Server) watchClose(cn *conn.Conn) {
	go func() {
		defer safe.Recover(s.deps.Logger, "conn close watcher", nil)

		<-cn.Closed()
		s.mu.Lock()
		if s.cn == cn {
			s.cn = nil
		}

		refs := s.refs
		preDial := s.deps.Config == nil || s.deps.Config.GetPreDial()
		eager := s.deps.Config != nil && s.deps.Config.GetEagerDial()

		start := refs > 0 && (preDial || eager) && !s.redialing
		if start {
			s.redialing = true
		}
		s.mu.Unlock()

		if start {
			go s.redialLoop(false)
		}
	}()
}

// redialLoop retries in the background with exponential backoff.
// immediate skips the first sleep — the eager kick wants
// NewClient-to-connected latency of one connect attempt. When the
// redial timeout expires (and
// redial-forever is off) only the background routine stops: demand
// dials keep working. An eager server (/eager-dial, re-read each
// iteration) never expires the loop; releasing the last reference
// remains its only terminator.
// A panic (foreign Dialer, config source) stops this background routine
// only — deliberately not restarted, to avoid a panic loop — and demand
// dials still reconnect the server on the next routed message.
func (s *Server) redialLoop(immediate bool) {
	defer func() {
		s.mu.Lock()
		s.redialing = false
		s.mu.Unlock()
	}()
	defer safe.Recover(s.deps.Logger, "redial loop", nil)

	cfg := s.deps.Config
	iv := 10 * time.Millisecond
	maxIv := 5 * time.Second
	mult := 2.0
	deadline := time.Now().Add(time.Hour)
	forever := false

	if cfg != nil {
		if v := cfg.GetRedialInterval(); v > 0 {
			iv = v
		}

		if v := cfg.GetMaxRedialInterval(); v > 0 {
			maxIv = v
		}

		if v := cfg.GetRedialBackoffMultiplier(); v > 1 {
			mult = v
		}

		if v := cfg.GetRedialTimeout(); v > 0 {
			deadline = time.Now().Add(v)
		}

		forever = cfg.GetRedialForever()
	}

	for {
		if immediate {
			immediate = false
		} else {
			time.Sleep(iv)
		}

		s.mu.Lock()
		gone := s.refs == 0
		s.mu.Unlock()

		if gone {
			return
		}

		if _, err := s.Conn(context.Background()); err == nil {
			if s.exitAfterSuccess() {
				return
			}
			// The connection dropped inside the flag-clear window:
			// watchClose saw redialing still up and skipped starting a
			// loop, so this loop remains the sole maintainer.
			continue
		}

		if next := time.Duration(float64(iv) * mult); next < maxIv {
			iv = next
		} else {
			iv = maxIv
		}

		if !forever && time.Now().After(deadline) &&
			(cfg == nil || !cfg.GetEagerDial()) {
			return
		}
	}
}

// exitAfterSuccess clears the redialing flag and verifies, in the same
// critical section, that the freshly dialed connection is still
// installed. A drop between the dial and the clear is observed by
// watchClose while the flag is up — it starts no loop — so when
// redial-after-drop is wanted the flag stays up and the caller keeps
// maintaining; a push-only eager client has no demand dial to recover
// with otherwise.
func (s *Server) exitAfterSuccess() bool {
	cfg := s.deps.Config
	wantRedial := cfg == nil || cfg.GetPreDial() || cfg.GetEagerDial()

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.cn == nil && s.refs > 0 && wantRedial {
		return false
	}

	s.redialing = false

	return true
}

// ensureConnected starts background connection maintenance for an
// eager server: one immediate connect attempt, then the standard
// redial loop. A server that is released, connected, mid-dial, or
// already maintained is left alone, so topology re-applies are
// idempotent. Never dials on the caller's goroutine.
func (s *Server) ensureConnected() {
	s.mu.Lock()

	skip := s.refs == 0 || s.cn != nil || s.dialing != nil || s.redialing
	if !skip {
		s.redialing = true
	}
	s.mu.Unlock()

	if skip {
		return
	}

	s.deps.Logger.Debug("eager dial", ilog.Event("eager_dial"), ilog.Server(s.addr))

	go s.redialLoop(true)
}
