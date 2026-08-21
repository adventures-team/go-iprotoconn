// Package conn implements a single iproto connection: the persistent
// reader and writer goroutines, the per-connection pending store that
// correlates responses to requests by (message type, sequence number)
// and tombstones cancelled attempts so that late responses are dropped
// silently, keepalive pings, the graceful shutdown handshake, and the
// bounded write queue with vectored write batching.
//
// conn knows nothing about message-type sets, marshaling, or Peer:
// higher layers adapt application handlers onto the Inbound contract
// and enforce type-space disjointness above this package. Because a
// persistent reader always runs, the pre-send health check reduces to
// IsClosed.
package conn

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/internal/safe"
	"github.com/adventures-team/go-iprotoconn/metrics"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// Sentinel errors, re-exported by the root package.
var (
	ErrConnClosed   = errors.New("iproto: connection closed")
	ErrQueueFull    = errors.New("iproto: write queue full")
	ErrShuttingDown = errors.New("iproto: connection shutting down")
	ErrMaxInFlight  = errors.New("iproto: max in-flight requests reached")

	// ErrNeverSent wraps a connection-loss rejection whose request
	// provably never reached the network: it was still in the
	// write queue, lay entirely beyond the bytes a failed write
	// accepted, or was submitted to an already-closed connection. The
	// dispatch layer may replay such requests safely.
	ErrNeverSent = errors.New("iproto: request never reached the network")
)

// Role is the network role, fixed at establishment.
type Role uint8

const (
	RoleDialer Role = iota
	RoleAcceptor
)

// Config is the layer-A configuration interface, read at the point of
// use. GetWriteQueueSize is the documented exception: it
// is read once at connection creation.
type Config interface {
	GetMaxPacketSize() int
	GetHeaderReadTimeout() time.Duration
	GetPayloadReadTimeout() time.Duration
	GetIdleTimeout() time.Duration  // 0 = disabled
	GetPingInterval() time.Duration // 0 = disabled
	GetPingRateLimit() int          // responses per second
	GetWriteQueueSize() int
	GetWriteBufferSize() int
	GetWriteTimeout() time.Duration
	GetMaxInFlight() int
	GetShutdownTimeout() time.Duration
	GetNetworkShutdownEnabled() bool
	GetCancelsEnabled() bool          // false: never emit Cancel control packets (legacy peers)
	GetConnectTimeout() time.Duration // used by dialing layers, carried for dialing layers
}

// PeerOps is the raw, connection-scoped send surface, implemented by
// *Conn. The server package wraps it into the typed Peer.
type PeerOps interface {
	Notify(ctx context.Context, typ uint32, payload []byte) error
	Invoke(ctx context.Context, typ uint32, payload []byte) ([]byte, error)
	RemoteAddr() net.Addr
	LocalAddr() net.Addr
	Closed() <-chan struct{}
}

// Inbound is the conn-level dispatch contract.
// HandlePacket runs on a dedicated per-packet goroutine so that the
// reader keeps processing control messages (Cancel, pings) while
// handlers execute. respond is nil for notifications (sequence
// number 0). The packet payload is valid only for the duration of the
// call; respond may be retained and invoked later.
type Inbound interface {
	HandlePacket(ctx context.Context, p wire.Packet, po PeerOps, respond func(payload []byte) error)
}

// Admitter is an optional Inbound capability implementing the handler
// saturation policy: Admit is called synchronously
// in the reader goroutine before every dispatch. Blocking inside Admit
// pauses the reader (the `pause` policy — TCP backpressure); returning
// an error sheds the packet (the `drop` policy and the dual-use
// coercion): conn drops it with a throttled warning and a
// `handler_saturated` drop count, sending no response. The adapter
// releases the admission slot when HandlePacket completes.
type Admitter interface {
	Admit(ctx context.Context) error
}

// Options configures a connection.
type Options struct {
	Config  Config
	Metrics metrics.Registry // nil = metrics.Nop
	Logger  *slog.Logger     // nil = ilog.DefaultThrottled()
	Pool    wire.Pool        // nil = wire.NopPool
	Inbound Inbound          // optional: dispatch target for peer-initiated messages
	Role    Role
}

// Conn is one established iproto connection.
type Conn struct {
	nc   net.Conn
	br   *bufio.Reader
	cfg  Config
	log  *slog.Logger
	pool wire.Pool
	inb  Inbound
	role Role
	met  connMetrics

	writeCh chan wire.Packet
	readArm wire.Armer // reader-owned deadline state (bounded slack)

	closed    chan struct{}
	closeOnce sync.Once

	baseCtx  context.Context // parent of inbound handler contexts
	baseStop context.CancelFunc

	mu         sync.Mutex
	err        error
	shutting   bool
	pending    map[uint64]*call
	inFlight   int
	inHandlers int // running inbound handler goroutines
	tombs      int // live tombstones; capped at GetMaxInFlight
	inReqs     map[uint32]context.CancelFunc
	sweepAt    time.Time

	peerShutdown chan struct{}
	peerShutOnce sync.Once
	shutOnce     sync.Once
	shutDone     chan struct{}

	ping pingState
}

type call struct {
	done    chan struct{}
	payload []byte
	err     error
	tomb    bool
	picked  bool // the writer took the packet into a write
	exp     time.Time
	grace   time.Duration // tombstone lifetime on cancellation
}

// tombGrace is the fallback tombstone lifetime for messages without a
// context deadline. Deadline-carrying messages (every dispatch-engine
// attempt) use their own remaining budget instead: a late response can
// arrive at most about one total request timeout after cancellation, so
// the entry lingers exactly as long as the message class warrants — a
// 100 ms call stops paying for its tombstone after 100 ms, a 10 s call
// keeps discarding silently for the full 10 s.
const tombGrace = 3 * time.Second

func pendingKey(typ, seq uint32) uint64 { return uint64(typ)<<32 | uint64(seq) }

// New wraps an established transport connection and starts its reader,
// writer and keepalive goroutines.
func New(nc net.Conn, opts Options) *Conn {
	if opts.Config == nil {
		panic("conn.New: nil Config")
	}

	if opts.Metrics == nil {
		opts.Metrics = metrics.Nop
	}

	if opts.Logger == nil {
		opts.Logger = ilog.DefaultThrottled()
	}

	if opts.Pool == nil {
		opts.Pool = wire.NopPool
	}

	qsize := opts.Config.GetWriteQueueSize()
	if qsize <= 0 {
		qsize = 1
	}

	ctx, stop := context.WithCancel(context.Background()) //nolint:gosec // G118: baseStop is retained on the Conn and called in close()

	c := &Conn{
		nc:           nc,
		br:           bufio.NewReader(nc),
		cfg:          opts.Config,
		log:          opts.Logger.With(ilogServer(nc)),
		pool:         opts.Pool,
		inb:          opts.Inbound,
		role:         opts.Role,
		met:          newConnMetrics(opts.Metrics, nc),
		writeCh:      make(chan wire.Packet, qsize),
		closed:       make(chan struct{}),
		baseCtx:      ctx,
		baseStop:     stop,
		pending:      make(map[uint64]*call),
		inReqs:       make(map[uint32]context.CancelFunc),
		peerShutdown: make(chan struct{}),
		shutDone:     make(chan struct{}),
	}
	go c.readLoop()
	go c.writeLoop()
	go c.pingLoop()

	return c
}

func (c *Conn) RemoteAddr() net.Addr    { return c.nc.RemoteAddr() }
func (c *Conn) LocalAddr() net.Addr     { return c.nc.LocalAddr() }
func (c *Conn) Closed() <-chan struct{} { return c.closed }

// Err returns the close error once Closed is done.
func (c *Conn) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.err
}

// IsClosed reports whether the connection has been torn down. It is
// the pre-send health check in its persistent-reader form: the reader
// flags closure on EOF or transport error, so no raw socket probe is
// needed.
func (c *Conn) IsClosed() bool {
	select {
	case <-c.closed:
		return true
	default:
		return false
	}
}

// Invoke sends one request attempt and awaits its response: it assigns
// a fresh sequence number, registers the pending entry, queues the
// write, and blocks until the response, ctx cancellation (which sends a
// Cancel and tombstones the entry for the message's own remaining
// deadline budget), or connection close. The returned payload buffer
// comes from the pool; the caller owns it.
func (c *Conn) Invoke(ctx context.Context, typ uint32, payload []byte) ([]byte, error) {
	grace := time.Duration(0)
	if dl, ok := ctx.Deadline(); ok {
		grace = time.Until(dl)
	}

	seq, cl, err := c.register(typ, grace)
	if err != nil {
		return nil, err
	}

	pkt := wire.Packet{Header: wire.Header{Type: typ, Len: uint32(len(payload)), Seq: seq}, Payload: payload}
	if err := c.enqueue(pkt, c.cfg.GetWriteTimeout()); err != nil {
		c.unregister(typ, seq)
		return nil, err
	}

	select {
	case <-cl.done:
		return cl.payload, cl.err
	case <-ctx.Done():
		c.cancelAttempt(typ, seq)
		return nil, ctx.Err()
	case <-c.closed:
		// close() signals c.closed before rejecting pending entries;
		// wait for the rejection so the error carries the sent /
		// never-sent classification.
		<-cl.done
		return nil, cl.err
	}
}

// Notify sends a fire-and-forget message (sequence number 0).
func (c *Conn) Notify(ctx context.Context, typ uint32, payload []byte) error {
	c.mu.Lock()
	shutting, closedErr := c.shutting, c.err
	c.mu.Unlock()

	if closedErr != nil {
		// Already closed: the packet provably never entered the queue
		// — distinct from the graceful-drain refusal below.
		return fmt.Errorf("%w: %w", ErrNeverSent, closedErr)
	}

	if shutting {
		return ErrShuttingDown
	}

	pkt := wire.Packet{Header: wire.Header{Type: typ, Len: uint32(len(payload)), Seq: 0}, Payload: payload}

	timeout := c.cfg.GetWriteTimeout()
	if dl, ok := ctx.Deadline(); ok {
		if until := time.Until(dl); until < timeout {
			timeout = until
		}
	}

	return c.enqueue(pkt, timeout)
}

func (c *Conn) register(typ uint32, grace time.Duration) (uint32, *call, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.err != nil {
		return 0, nil, fmt.Errorf("%w: %w", ErrNeverSent, c.err)
	}

	if c.shutting {
		return 0, nil, ErrShuttingDown
	}

	if maxIF := c.cfg.GetMaxInFlight(); maxIF > 0 && c.inFlight >= maxIF {
		return 0, nil, ErrMaxInFlight
	}

	c.sweepTombstonesLocked()

	seq := wire.NextSeq()
	cl := &call{done: make(chan struct{}), grace: grace}
	c.pending[pendingKey(typ, seq)] = cl
	c.inFlight++

	return seq, cl, nil
}

func (c *Conn) unregister(typ, seq uint32) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if _, ok := c.pending[pendingKey(typ, seq)]; ok {
		delete(c.pending, pendingKey(typ, seq))
		c.inFlight--
	}
}

// errTombstoneOverflow is the close error of a connection recycled
// because its tombstone count exceeded the cap: the peer accepts
// requests but does not answer them, so the correlation state would
// otherwise grow with the request rate.
var errTombstoneOverflow = errors.New("iproto: tombstone cap exceeded")

// cancelAttempt converts the pending entry into a tombstone — living
// for the message's own deadline budget, or tombGrace when it had
// none — and sends a best-effort Cancel control message. Tombstones
// are capped in number at GetMaxInFlight() (0 = uncapped); exceeding
// the cap forcibly recycles the connection, bounding memory against a
// peer that never answers.
func (c *Conn) cancelAttempt(typ, seq uint32) {
	c.mu.Lock()

	cl, ok := c.pending[pendingKey(typ, seq)]
	if ok && !cl.tomb {
		grace := cl.grace
		if grace <= 0 {
			grace = tombGrace
		}

		cl.tomb = true
		cl.exp = time.Now().Add(grace)
		c.inFlight--
		c.tombs++
	}

	overflow := ok && c.tombs > c.cfg.GetMaxInFlight() && c.cfg.GetMaxInFlight() > 0
	c.mu.Unlock()

	if overflow {
		c.log.Error("tombstone cap exceeded: recycling connection",
			ilog.Event("tombstone_overflow"), slog.Int("cap", c.cfg.GetMaxInFlight()))
		// The abort records iproto_connections_closed_total with the
		// tombstone_overflow reason.
		c.Abort("tombstone_overflow", errTombstoneOverflow)

		return
	}

	if !ok {
		return
	}

	// Legacy peers may treat an unknown control type as a protocol error and
	// close the connection; /cancels-enabled = false suppresses the wire packet.
	// The tombstone above still swallows the late response either way.
	if !c.cfg.GetCancelsEnabled() {
		return
	}

	var buf [4]byte

	buf[0] = byte(seq)
	buf[1] = byte(seq >> 8)
	buf[2] = byte(seq >> 16)
	buf[3] = byte(seq >> 24)
	pkt := wire.Packet{Header: wire.Header{Type: wire.TypeCancel, Len: 4, Seq: 0}, Payload: buf[:]}
	// Best-effort: never block the caller on cancellation.
	select {
	case c.writeCh <- pkt:
		c.met.cancelsSent.Inc()
	default:
	}
}

// sweepTombstonesLocked drops expired tombstones; called under c.mu at
// a low rate from the register path. With no tombstones outstanding —
// the common case — it returns before reading the clock.
func (c *Conn) sweepTombstonesLocked() {
	if c.tombs == 0 {
		return
	}

	now := time.Now()
	if now.Before(c.sweepAt) {
		return
	}

	c.sweepAt = now.Add(time.Second)
	for k, cl := range c.pending {
		if cl.tomb && now.After(cl.exp) {
			delete(c.pending, k)
			c.tombs--
		}
	}
}

// Drop forcibly closes the connection: no shutdown
// packet, all pending requests rejected.
func (c *Conn) Drop(err error) {
	if err == nil {
		err = ErrConnClosed
	}

	c.close("dropped", err)
}

// Abort forcibly closes the connection with a specific close reason for
// the iproto_connections_closed_total metric (e.g., "rate_limit").
func (c *Conn) Abort(reason string, err error) {
	if err == nil {
		err = ErrConnClosed
	}

	c.close(reason, err)
}

// Shutdown runs the graceful shutdown handshake:
// stop new outgoing requests, drain both roles — outbound pending
// requests and running inbound handlers (their responses flush ahead of
// the shutdown packet on the write queue) — exchange shutdown packets,
// close. It is idempotent; concurrent calls wait for the first to
// finish.
func (c *Conn) Shutdown(ctx context.Context) error {
	c.shutOnce.Do(func() {
		defer close(c.shutDone)

		c.mu.Lock()
		c.shutting = true
		alreadyClosed := c.err != nil
		c.mu.Unlock()

		if alreadyClosed {
			return
		}

		deadline := time.Now().Add(c.cfg.GetShutdownTimeout())

		// Drain outbound pending requests and inbound handlers still
		// executing; the peer keeps receiving responses meanwhile.
		tick := time.NewTicker(5 * time.Millisecond)
		defer tick.Stop()

	drain:
		for {
			c.mu.Lock()
			n := c.inFlight + c.inHandlers
			c.mu.Unlock()

			if n == 0 {
				break
			}

			select {
			case <-tick.C:
				if time.Now().After(deadline) {
					break drain
				}
			case <-ctx.Done():
				break drain
			case <-c.closed:
				return
			}
		}

		// Send our shutdown packet and await the peer's.
		pkt := wire.Packet{Header: wire.Header{Type: wire.TypeShutdown, Len: 0, Seq: 0}}

		_ = c.enqueue(pkt, time.Until(deadline))
		select {
		case <-c.peerShutdown:
		case <-time.After(time.Until(deadline)):
		case <-ctx.Done():
		case <-c.closed:
			return
		}

		c.close("shutdown", ErrConnClosed)
	})

	select {
	case <-c.shutDone:
	case <-ctx.Done():
		return ctx.Err()
	}

	return nil
}

func (c *Conn) closeErr() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.err != nil {
		return c.err
	}

	return ErrConnClosed
}

// close tears the connection down exactly once: transport closed,
// handler contexts cancelled, pending requests rejected.
func (c *Conn) close(reason string, err error) {
	c.closeOnce.Do(func() {
		if err == nil {
			err = ErrConnClosed
		}

		wrapped := fmt.Errorf("%w: %w", ErrConnClosed, err)
		if errors.Is(err, ErrConnClosed) {
			wrapped = err
		}

		c.mu.Lock()
		c.err = wrapped
		c.shutting = true
		pending := c.pending
		c.pending = make(map[uint64]*call)
		c.inFlight = 0
		c.mu.Unlock()

		close(c.closed)
		_ = c.nc.Close()
		c.baseStop() // cancel all in-flight inbound handler contexts

		for _, cl := range pending {
			if cl.tomb {
				continue // tombstoned entries are not pending
			}

			cl.err = wrapped
			if !cl.picked {
				// Provably never reached the network: still in the
				// write queue at teardown, or beyond a failed write's
				// accepted bytes.
				cl.err = fmt.Errorf("%w: %w", ErrNeverSent, wrapped)
			}

			close(cl.done)
		}
		// close runs on whatever goroutine triggered it (possibly a
		// caller's): the foreign tail — metrics registry, log handler —
		// must not re-panic out of it.
		safe.Call(nil, "close metrics", func() { c.met.closed(reason).Inc() })
		safe.Call(nil, "close log", func() {
			c.log.Debug("connection closed", slog.String("reason", reason), slog.Any("err", err))
		})
	})
}
