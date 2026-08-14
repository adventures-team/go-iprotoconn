package server

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"

	"github.com/adventures-team/go-iprotoconn/ilog"
)

// Incoming is the wire-level view of a received request or notification
// handed to handlers. (Named Incoming, not Request: that name belongs
// to the marshalable-message interface.) The payload is valid only for
// the duration of the handler call.
type Incoming struct {
	Type, Seq  uint32
	Payload    []byte
	RemoteAddr net.Addr
	LocalAddr  net.Addr
}

// IsNotification reports whether the message expects no response.
func (in *Incoming) IsNotification() bool { return in.Seq == 0 }

// ResponseWriter sends the response for one request.
type ResponseWriter interface {
	// WriteResponse responds with the request's own type and sequence
	// number. The response write timeout applies.
	WriteResponse(payload []byte) error
	// Peer returns the connection-scoped view of the remote endpoint;
	// retainable beyond the handler call.
	Peer() Peer
}

// Handler serves inbound iproto messages.
type Handler interface {
	ServeIProto(ctx context.Context, req *Incoming, w ResponseWriter)
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, req *Incoming, w ResponseWriter)

func (f HandlerFunc) ServeIProto(ctx context.Context, req *Incoming, w ResponseWriter) {
	f(ctx, req, w)
}

// Mux routes messages by type. Registration must finish before the mux
// is attached; attaching freezes it, after which the type map is read
// lock-free — Serves sits on every outbound send for disjointness
// enforcement, and ServeIProto on every inbound dispatch.
type Mux struct {
	mu     sync.Mutex  // guards m and frozen transitions
	frozen atomic.Bool // once true, m is immutable and read without mu
	m      map[uint32]Handler
	log    atomic.Pointer[slog.Logger]
}

// NewMux returns an empty multiplexer.
func NewMux() *Mux {
	return &Mux{m: make(map[uint32]Handler)}
}

// Handle registers h for message type typ. It fails with
// ErrDuplicateType on a second registration for the same type and with
// ErrMuxFrozen after the mux has been attached.
func (m *Mux) Handle(typ uint32, h Handler) error {
	if h == nil {
		return errNilHandler
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if m.frozen.Load() {
		return ErrMuxFrozen
	}

	if _, dup := m.m[typ]; dup {
		return ErrDuplicateType
	}

	m.m[typ] = h

	return nil
}

// MustHandle is Handle panicking on error — the startup idiom.
func (m *Mux) MustHandle(typ uint32, h Handler) {
	if err := m.Handle(typ, h); err != nil {
		panic(err)
	}
}

// Serves reports whether typ has a registered handler (TypeSet). Once
// the mux is frozen the lookup is lock-free: every registration
// happens-before the frozen store (both under mu), so a reader that
// observes the atomic as true sees the completed, immutable map.
func (m *Mux) Serves(typ uint32) bool {
	if m.frozen.Load() {
		_, ok := m.m[typ]
		return ok
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	_, ok := m.m[typ]

	return ok
}

// Freeze makes the registration set immutable (TypeSet) and switches
// Serves and ServeIProto to lock-free reads; idempotent.
func (m *Mux) Freeze() {
	m.mu.Lock()
	m.frozen.Store(true)
	m.mu.Unlock()
}

// SetLogger sets the logger used for unhandled-type reports; attach
// points call it so the mux shares the endpoint's (throttled) logger.
func (m *Mux) SetLogger(log *slog.Logger) {
	m.log.Store(log)
}

// ServeIProto dispatches to the registered handler; a message type with
// no handler is discarded with a throttled error log — no response is
// sent, so the caller fails by timeout. Like Serves, the lookup is
// lock-free once the mux is frozen.
func (m *Mux) ServeIProto(ctx context.Context, req *Incoming, w ResponseWriter) {
	var h Handler
	if m.frozen.Load() {
		h = m.m[req.Type]
	} else {
		m.mu.Lock()
		h = m.m[req.Type]
		m.mu.Unlock()
	}

	if h == nil {
		log := m.log.Load()
		if log == nil {
			log = ilog.DefaultThrottled()
		}

		log.ErrorContext(ctx, "no handler registered for message type",
			ilog.Event("unhandled_type"), ilog.MsgType(req.Type))

		return
	}

	h.ServeIProto(ctx, req, w)
}

var errNilHandler = errors.New("iproto: nil handler")

// Recover is middleware that catches handler panics, logging the error
// and stack trace instead of crashing the process.
func Recover(log *slog.Logger) func(Handler) Handler {
	return func(next Handler) Handler {
		return &recoverHandler{next: next, log: log}
	}
}

type recoverHandler struct {
	next Handler
	log  *slog.Logger
}

func (r *recoverHandler) ServeIProto(ctx context.Context, req *Incoming, w ResponseWriter) {
	defer func() {
		if p := recover(); p != nil {
			log := r.log
			if log == nil {
				log = ilog.DefaultThrottled()
			}

			log.ErrorContext(ctx, "handler panic recovered",
				ilog.Event("handler_panic"), ilog.MsgType(req.Type), slog.Any("panic", p))
		}
	}()

	r.next.ServeIProto(ctx, req, w)
}

// Forward TypeSet through Recover so enforcement stays precise.
func (r *recoverHandler) Serves(typ uint32) bool {
	if ts, ok := r.next.(TypeSet); ok {
		return ts.Serves(typ)
	}

	return true
}

func (r *recoverHandler) Freeze() {
	if ts, ok := r.next.(TypeSet); ok {
		ts.Freeze()
	}
}
