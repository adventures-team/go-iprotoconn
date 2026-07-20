// Package server implements the accepting side of the protocol and the
// symmetric-messaging surface shared by both network roles: Handler and
// Mux for inbound dispatch with typed-registration support, the Peer
// handle for peer-initiated sends with type-space disjointness
// enforcement, middleware, the adapter bridging handlers onto the
// conn-level Inbound contract, and the accept loop with its connection
// limit and per-connection rate limiting.
//
// Messaging is symmetric between the network roles: either peer of a
// connection may send requests and notifications once a handler is
// attached, provided the message types an endpoint serves stay disjoint
// from the types it sends.
package server

import "errors"

// Message contracts, declared structurally: the method sets are
// identical to iproto.Marshaler / iproto.Unmarshaler but are spelled
// with builtin types only, so this package needs no go-iproto import.
// The root package aliases these names and guards the equivalence at
// compile time.

// Cmder yields a message's iproto command (message type). It must be
// receiver-independent: registration invokes it on a zero value.
type Cmder interface{ Cmd() uint32 }

// Request is a marshalable message carrying its own command.
type Request interface {
	Cmder
	MarshalIProto([]byte) ([]byte, error)
}

// Response is an unmarshalable message.
type Response interface {
	UnmarshalIProto([]byte) ([]byte, error)
}

// Sentinel errors.
var (
	// ErrTypeHandledLocally rejects a send whose message type is served
	// by this endpoint's own attached handler (type-space disjointness:
	// the wire header has no request/response flag, so served and sent
	// type sets must not overlap).
	ErrTypeHandledLocally = errors.New("iproto: message type is handled locally")
	// ErrDuplicateType rejects a second registration for a message type.
	ErrDuplicateType = errors.New("iproto: duplicate handler registration for message type")
	// ErrMuxFrozen rejects registration after the mux has been attached.
	ErrMuxFrozen = errors.New("iproto: mux is frozen (already attached)")
	// ErrStrictUnmarshal reports a non-empty unmarshal remainder in
	// strict mode.
	ErrStrictUnmarshal = errors.New("iproto: non-empty tail after unmarshal (strict mode)")
	// ErrNoResponseChannel reports WriteResponse on a notification.
	ErrNoResponseChannel = errors.New("iproto: notification has no response channel")
)

// RawRequest and RawResponse are the raw-[]byte escape hatch. Both are
// pure values — no I/O and hence no context: the context is carried by
// the Peer.Notify / Peer.Call invocation they are passed to.

// RawRequest wraps a raw payload: Cmd() returns cmd and MarshalIProto
// appends payload verbatim.
func RawRequest(cmd uint32, payload []byte) Request {
	return rawRequest{cmd: cmd, payload: payload}
}

type rawRequest struct {
	cmd     uint32
	payload []byte
}

func (r rawRequest) Cmd() uint32 { return r.cmd }

func (r rawRequest) MarshalIProto(b []byte) ([]byte, error) {
	return append(b, r.payload...), nil
}

// RawResponse is a Response sink: UnmarshalIProto copies the payload
// into the slice (the source buffer is pooled) and returns an empty
// tail.
type RawResponse []byte

func (r *RawResponse) UnmarshalIProto(b []byte) ([]byte, error) {
	*r = append((*r)[:0], b...)
	return nil, nil
}

// TypeSet is the optional capability behind disjointness enforcement
// and mux freezing. *Mux implements it; middleware that
// wraps a whole handler (rather than individual registered handlers)
// must forward it to keep enforcement precise. A handler without
// TypeSet is treated as serving every message type, which makes all
// outbound sends on that endpoint fail with ErrTypeHandledLocally.
type TypeSet interface {
	Serves(typ uint32) bool
	Freeze() // idempotent; called by attach points (server.New, Client.Handle)
}
