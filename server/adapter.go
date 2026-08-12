package server

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/wire"
)

var errSaturated = errors.New("iproto: handler pool saturated")

// InboundOptions configures the Handler → conn.Inbound bridge.
type InboundOptions struct {
	Handler Handler
	Pool    wire.Pool
	Logger  *slog.Logger

	// StrictUnmarshal governs Peer.Call decode; read on the fly.
	StrictUnmarshal func() bool
	// SaturationPolicy returns "pause" or "drop"; read on the fly.
	// Ignored unless MaxConcurrent > 0.
	SaturationPolicy func() string
	// DropOnly coerces pause to drop; the client side always sets it,
	// because pausing a reader that also awaits its own responses would
	// starve them.
	DropOnly bool
	// MaxConcurrent bounds concurrent handler executions; 0 = unbounded.
	MaxConcurrent int
	// RateAllow, when non-nil, is consulted per inbound application
	// packet; returning false closes the connection.
	RateAllow func() bool
}

// NewInbound bridges a Handler onto the conn-level Inbound contract:
// it wraps PeerOps into the typed Peer, injects it into handler
// contexts, and implements the saturation policy via the Admitter
// capability.
func NewInbound(o InboundOptions) conn.Inbound {
	if o.Pool == nil {
		o.Pool = wire.NopPool
	}

	if o.Logger == nil {
		o.Logger = ilog.DefaultThrottled()
	}

	ib := &inbound{o: o}
	if ts, ok := o.Handler.(TypeSet); ok {
		ib.types = ts
	}

	if o.MaxConcurrent > 0 {
		ib.sem = make(chan struct{}, o.MaxConcurrent)
	}

	return ib
}

type inbound struct {
	o     InboundOptions
	types TypeSet
	sem   chan struct{}

	mu   sync.Mutex
	peer *connPeer
	cn   *conn.Conn
}

// Bind gives the adapter its connection handle, used to close the
// connection on rate-limit violations. Called once, right after
// conn.New.
func (ib *inbound) Bind(c *conn.Conn) {
	ib.mu.Lock()
	ib.cn = c
	ib.mu.Unlock()
}

// Admit implements the handler saturation policy:
// blocking here pauses the connection reader; an error sheds the packet.
func (ib *inbound) Admit(ctx context.Context) error {
	if ib.sem == nil {
		return nil
	}

	pause := !ib.o.DropOnly
	if ib.o.SaturationPolicy != nil && ib.o.SaturationPolicy() == "drop" {
		pause = false
	}

	if pause {
		select {
		case ib.sem <- struct{}{}:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}

	select {
	case ib.sem <- struct{}{}:
		return nil
	default:
		return errSaturated
	}
}

func (ib *inbound) HandlePacket(ctx context.Context, p wire.Packet, po conn.PeerOps, respond func([]byte) error) {
	if ib.sem != nil {
		defer func() { <-ib.sem }()
	}

	if ib.o.RateAllow != nil && !ib.o.RateAllow() {
		ib.mu.Lock()
		cn := ib.cn
		ib.mu.Unlock()

		if cn != nil {
			cn.Abort("rate_limit", errors.New("iproto: per-connection rate limit exceeded"))
		}

		return
	}

	peer := ib.peerFor(po)
	inc := Incoming{
		Type:       p.Type,
		Seq:        p.Seq,
		Payload:    p.Payload,
		RemoteAddr: po.RemoteAddr(),
		LocalAddr:  po.LocalAddr(),
	}
	rw := &responseWriter{respond: respond, peer: peer}
	ib.o.Handler.ServeIProto(withPeer(ctx, peer), &inc, rw)
}

func (ib *inbound) peerFor(po conn.PeerOps) *connPeer {
	ib.mu.Lock()
	defer ib.mu.Unlock()

	if ib.peer == nil {
		ib.peer = &connPeer{po: po, types: ib.types, strict: ib.o.StrictUnmarshal, pool: ib.o.Pool}
	}

	return ib.peer
}

type responseWriter struct {
	respond func([]byte) error
	peer    Peer
}

func (w *responseWriter) WriteResponse(payload []byte) error {
	if w.respond == nil {
		return ErrNoResponseChannel
	}

	return w.respond(payload)
}

func (w *responseWriter) Peer() Peer { return w.peer }

// tokenBucket is the per-connection packet rate limiter.
type tokenBucket struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time
	rate   func() int // packets per second; ≤0 disables
	burst  func() int // bucket capacity
}

func newTokenBucket(rate, burst func() int) *tokenBucket {
	return &tokenBucket{rate: rate, burst: burst, last: time.Now(), tokens: float64(burst())}
}

func (tb *tokenBucket) allow() bool {
	r := tb.rate()
	if r <= 0 {
		return true
	}

	b := tb.burst()
	if b <= 0 {
		b = r
	}

	tb.mu.Lock()
	defer tb.mu.Unlock()

	// Refill lazily: consuming a token needs no clock; the elapsed
	// time since tb.last is credited in full when the bucket runs dry,
	// so the admit/deny decisions are unchanged.
	if tb.tokens >= 1 {
		tb.tokens--
		return true
	}

	now := time.Now()
	tb.tokens += now.Sub(tb.last).Seconds() * float64(r)

	tb.last = now
	if tb.tokens > float64(b) {
		tb.tokens = float64(b)
	}

	if tb.tokens < 1 {
		return false
	}

	tb.tokens--

	return true
}
