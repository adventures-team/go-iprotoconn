package server

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/internal/safe"
	"github.com/adventures-team/go-iprotoconn/metrics"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// Config is the server's layer-A configuration interface, read on the
// fly.
type Config interface {
	GetListenAddr() string
	GetMaxConnections() int
	GetRateLimit() int      // packets per second per connection
	GetRateLimitBurst() int // token bucket capacity
	GetResponseWriteTimeout() time.Duration
	GetHandlerSaturationPolicy() string // "pause" | "drop"
	GetStrictUnmarshal() bool
}

// Options carries the server's cross-cutting dependencies.
type Options struct {
	ConnConfig conn.Config // required
	Metrics    metrics.Registry
	Logger     *slog.Logger
	Pool       wire.Pool
	// MaxConcurrentHandlers bounds concurrent handler executions; the
	// saturation policy (Config) applies once it is reached. 0 =
	// unbounded.
	MaxConcurrentHandlers int
}

// Server accepts connections and dispatches inbound messages to the
// handler.
type Server struct {
	cfg Config
	h   Handler
	o   Options

	active   atomic.Int64
	mu       sync.Mutex
	lns      []net.Listener
	conns    map[*conn.Conn]struct{}
	shutdown bool
	wg       sync.WaitGroup
}

// New builds a server. Attaching freezes the handler's TypeSet
// and, for a *Mux, wires in the server's logger.
func New(cfg Config, h Handler, o Options) *Server {
	if cfg == nil {
		panic("server.New: nil Config")
	}

	if h == nil {
		panic("server.New: nil Handler")
	}

	if o.ConnConfig == nil {
		panic("server.New: nil Options.ConnConfig")
	}

	if o.Metrics == nil {
		o.Metrics = metrics.Nop
	}

	if o.Logger == nil {
		o.Logger = ilog.DefaultThrottled()
	}

	if o.Pool == nil {
		o.Pool = wire.NewPool()
	}

	if ts, ok := h.(TypeSet); ok {
		ts.Freeze()
	}

	if m, ok := h.(*Mux); ok {
		m.SetLogger(o.Logger)
	}

	return &Server{cfg: cfg, h: h, o: o, conns: make(map[*conn.Conn]struct{})}
}

// ListenAndServe binds GetListenAddr() and serves until ctx is
// cancelled. An address containing '/' is a Unix socket path.
func (s *Server) ListenAndServe(ctx context.Context) error {
	addr := s.cfg.GetListenAddr()

	network := "tcp"
	if strings.ContainsRune(addr, '/') {
		network = "unix"
	}

	ln, err := net.Listen(network, addr)
	if err != nil {
		return err
	}

	return s.Serve(ctx, ln)
}

// Serve runs the accept loop on ln: temporary
// accept errors back off exponentially (5 ms doubling to 1 s), the
// connection limit rejects immediately, and each accepted connection
// gets a per-connection token-bucket rate limiter. A panic in the loop
// (config source, metrics registry) is returned as an error with the
// listener closed — established connections keep running; the process
// never crashes.
func (s *Server) Serve(ctx context.Context, ln net.Listener) (err error) {
	defer func() { _ = ln.Close() }()
	defer safe.Recover(s.o.Logger, "server accept loop", func(r any) {
		err = fmt.Errorf("iproto: server accept loop: %w", safe.Err(r))
	})

	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()

		_ = ln.Close()

		return errors.New("iproto: server is shut down")
	}

	s.lns = append(s.lns, ln)
	s.mu.Unlock()

	rejected := s.o.Metrics.Counter("iproto_connections_rejected_total",
		metrics.Labels{metrics.L("server", ln.Addr().String())})
	s.o.Metrics.GaugeFunc("iproto_active_connections",
		metrics.Labels{metrics.L("server", ln.Addr().String())},
		func() float64 { return float64(s.active.Load()) })

	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()

	backoff := 5 * time.Millisecond

	for {
		nc, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}

			s.o.Logger.WarnContext(ctx, "accept error", slog.Any("err", err))

			select {
			case <-time.After(backoff):
			case <-ctx.Done():
				return nil
			}

			if backoff *= 2; backoff > time.Second {
				backoff = time.Second
			}

			continue
		}

		backoff = 5 * time.Millisecond

		if maxConns := s.cfg.GetMaxConnections(); maxConns > 0 && s.active.Load() >= int64(maxConns) {
			rejected.Inc()
			s.o.Logger.ErrorContext(ctx, "connection rejected: MaxConnections reached",
				ilog.Event("conn_rejected"), ilog.Server(nc.RemoteAddr().String()))
			_ = nc.Close()

			continue
		}

		s.startConn(nc)
	}
}

func (s *Server) startConn(nc net.Conn) {
	bucket := newTokenBucket(s.cfg.GetRateLimit, s.cfg.GetRateLimitBurst)
	ib := NewInbound(InboundOptions{
		Handler:          s.h,
		Pool:             s.o.Pool,
		Logger:           s.o.Logger,
		StrictUnmarshal:  s.cfg.GetStrictUnmarshal,
		SaturationPolicy: s.cfg.GetHandlerSaturationPolicy,
		MaxConcurrent:    s.o.MaxConcurrentHandlers,
		RateAllow:        bucket.allow,
	})
	c := conn.New(nc, conn.Options{
		Config:  s.o.ConnConfig,
		Metrics: s.o.Metrics,
		Logger:  s.o.Logger,
		Pool:    s.o.Pool,
		Inbound: ib,
		Role:    conn.RoleAcceptor,
	})
	ib.(*inbound).Bind(c)

	s.active.Add(1)
	s.mu.Lock()
	if s.shutdown {
		s.mu.Unlock()
		c.Drop(nil)
		s.active.Add(-1)

		return
	}

	s.conns[c] = struct{}{}
	s.mu.Unlock()

	s.wg.Add(1)

	go func() {
		defer s.wg.Done()
		defer safe.Recover(s.o.Logger, "conn tracker", nil)

		<-c.Closed()
		s.active.Add(-1)
		s.mu.Lock()
		delete(s.conns, c)
		s.mu.Unlock()
	}()
}

// Shutdown stops accepting, then runs the graceful shutdown handshake
// on every open connection concurrently.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.shutdown = true
	lns := s.lns
	s.lns = nil

	conns := make([]*conn.Conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()

	for _, ln := range lns {
		_ = ln.Close()
	}

	var wg sync.WaitGroup
	for _, c := range conns {
		wg.Add(1)

		go func() {
			defer wg.Done()
			defer safe.Recover(s.o.Logger, "conn shutdown", func(any) { c.Drop(nil) })

			_ = c.Shutdown(ctx)
		}()
	}

	done := make(chan struct{})

	go func() { wg.Wait(); s.wg.Wait(); close(done) }()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		for _, c := range conns {
			c.Drop(ctx.Err())
		}

		return ctx.Err()
	}
}
