// Package iprotoconn is a client/server library for the iproto wire
// protocol: request/response and fire-and-forget messaging over TCP or
// Unix stream sockets, framed by a fixed 12-byte header with
// application-defined payloads (github.com/adventures-team/go-iproto is the
// preferred serialization).
//
// The client routes calls across a sharded cluster of masters and
// replicas configured from an onlineconf Module or Subtree, with
// retries, hedging, a retry budget, per-shard circuit breakers, and
// request cancellation propagated to servers. The server dispatches to
// typed handlers registered on a Mux with compile-time checking.
// Messaging is symmetric: servers push notifications or issue calls to
// connected clients through retainable Peer handles, and clients
// receive them by attaching their own Mux via [Client.Handle]. A
// client that only receives sets /eager-dial to maintain its
// connections without sending (connections are otherwise dialed on
// demand by the first outbound message).
//
// # Protocol
//
// Every packet is a 12-byte little-endian header — message type,
// payload length, sequence number — followed by an opaque payload.
// Message types below 0xFF00 belong to the application; above them sit
// the control messages (ping, shutdown, cancel) and a reserved range.
// Sequence number 0 marks notifications and control messages; every
// request attempt draws a fresh nonzero number from a process-wide
// counter, and a response echoes the request's type and sequence number
// back on the same connection. There is no version negotiation, no
// checksums and no compression; recovery from a desynchronized stream
// is closing the connection.
//
// # Security model
//
// The protocol assumes a trusted internal network: there is no
// authentication, authorization, or encryption. Never expose an iproto
// endpoint to untrusted traffic — front it with a gateway that
// authenticates and admission-controls. Within that trust model the
// library hardens itself against misbehaving peers and accidental
// overload: connection and per-connection packet-rate limits, staged
// read deadlines against trickle attacks, a payload size cap checked
// before allocation, throttled logging, per-connection isolation of
// request tracking and cancellation, and panic containment — a panic in
// a handler or a plugged-in dependency costs at most a request or a
// connection, never the process.
//
// # Delivery guarantees
//
// Request/response is at-least-once when retries are enabled (the
// default): a retried or hedged request may execute more than once, and
// cancellation is best-effort — make handlers idempotent, or disable
// retries by setting [WithMaxTries] to 1 for at-most-once.
// Notifications are best-effort: no acknowledgement, and loss on queue
// overflow or connection failure is silent. There is no exactly-once
// and no cross-request ordering.
//
// # Calls, retries and timeouts
//
// A call runs under a total hard deadline (/request-timeout, 500 ms by
// default, combined with the caller's context) that is never retried
// past. Attempts failing with hard or network outcomes are retried on
// other servers with exponential backoff, up to /max-tries and within a
// sliding-window retry budget that damps retry storms; the optional
// per-attempt timeout (/attempt-timeout) turns hung attempts into
// retryable failures, and the [RetryEarly] flag adds hedged duplicate
// requests against tail latency. A shard whose recent calls mostly
// failed is fast-failed with [ErrBreakerOpen] until its circuit
// breaker's probes succeed. See the Outcome constants for how responses
// are classified.
//
// # Replicas
//
// Masters accept reads and writes, replicas reads only. Calls go to
// masters unless replica preference is selected per call
// ([WithUseReplica], [WithFrom]) or per request type ([ReplicaUser]).
// Replica preference falls back to masters when replicas fail — during
// selection and across retries — unless /master-fallback is false.
//
// # Strict unmarshal
//
// Decoding a response ignores a non-empty tail left by UnmarshalIProto
// by default. Strict mode — per call with [WithStrictUnmarshal], global
// with /strict-unmarshal — fails such calls with [ErrStrictUnmarshal]
// instead, catching drifting message definitions early.
//
// Examples of the client, server, and server-push flows accompany
// [NewClient], [Handle], and [Client.Handle].
package iprotoconn

import (
	"context"
	"errors"

	iproto "github.com/adventures-team/go-iproto"

	"github.com/adventures-team/go-iprotoconn/breaker"
	"github.com/adventures-team/go-iprotoconn/cluster"
	"github.com/adventures-team/go-iprotoconn/config"
	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/dispatch"
	"github.com/adventures-team/go-iprotoconn/server"
)

// Request, Response and Cmder are aliases, not new types: the
// definitions live in server
// so that Peer can accept them without a dependency cycle; the root
// re-exports the same type identities and guards drift at compile time.

type (
	Request  = server.Request  // = iproto.Marshaler + Cmd() uint32
	Response = server.Response // = iproto.Unmarshaler
	Cmder    = server.Cmder
)

// Compile-time drift guards against go-iproto's interfaces.
var (
	_ iproto.Marshaler   = (Request)(nil)
	_ iproto.Unmarshaler = (Response)(nil)
)

// Mux and the types below are re-exported so simple-API users import
// one package.

type (
	Mux      = server.Mux
	Handler  = server.Handler
	Incoming = server.Incoming
	Peer     = server.Peer
	RolePref = cluster.RolePref
	Dialer   = cluster.Dialer
	Outcome  = breaker.Outcome

	// ConfigSource is satisfied by *onlineconf.Module and
	// *onlineconf.Subtree (structurally — no onlineconf import here).
	ConfigSource = config.Source

	// Error is the classified call error.
	Error = dispatch.Error
)

// Role preferences select which servers of a shard a call may be
// routed to. Master is the default: with no [WithFrom] or [WithUseReplica]
// option and no [ReplicaUser] implementation on the request type, calls
// go to masters only. Override it per call with [WithFrom] or
// [WithUseReplica], or per request type by implementing UseReplica.
//
// Replica preference falls back to masters — both during selection and
// across retries — unless /master-fallback is set to false;
// ReplicaThenMaster requests that fallback explicitly, regardless of
// the setting, and MasterThenReplica is its mirror image.
const (
	Master            = cluster.Master
	Replica           = cluster.Replica
	MasterThenReplica = cluster.MasterThenReplica
	ReplicaThenMaster = cluster.ReplicaThenMaster
)

// Outcomes classify the result of every attempt and drive retries,
// server freezing and the circuit breaker.
//
// [OutcomeOK] completes the call. [OutcomeSoft] is an application-level
// failure carried by an otherwise healthy response (say, "record not
// found"): the call completes immediately with the decoded response and
// a soft [Error] — the server is not frozen, the breaker records a
// success, nothing is retried. [OutcomeHard] means the responding
// server itself is unhealthy (say, a storage failure reported in the
// payload): the server is frozen and deprioritized, the breaker records
// an error, and the attempt is retried on another server — exactly like
// [OutcomeNetwork], which the transport assigns on dial, I/O and
// timeout failures.
//
// A typed [WithClassifier] callback (or its raw-payload form,
// [WithClassifierRaw]) assigns outcomes to responses; without one,
// every response is [OutcomeOK], and a response the typed classifier
// cannot decode is [OutcomeHard] — an undecodable response marks the
// server unusable. Retries and hedges appear in the
// iproto_retries_total metric (retry_type = regular, early or soft) and
// breaker reactions in iproto_circuit_breaker_state and
// iproto_circuit_breaker_transitions_total.
const (
	OutcomeOK      = breaker.OutcomeOK
	OutcomeSoft    = breaker.OutcomeSoft
	OutcomeHard    = breaker.OutcomeHard
	OutcomeNetwork = breaker.OutcomeNetwork
)

// Retry flags tune the retry strategy, per call with [WithRetryFlags]
// or globally via /retry-flags; the configured default is [RetrySafe]
// alone.
//
// [RetryEarly] enables hedging: when no response has arrived within the
// early timeout (/early-timeout, 50 ms by default, overridable with
// [WithEarlyTimeout]), up to /hedge-fanout (default 2) duplicate copies
// of the request are additionally sent to other servers of the shard,
// each as a fresh attempt. The original stays in flight; the first OK
// or soft response wins, the losing attempts are cancelled, and their
// late responses are discarded silently (counted in
// iproto_speculative_waste_total). Hedges consume the retry budget and
// appear as retry_type="early" in iproto_retries_total, and hedging
// suspends itself while the shard's circuit breaker is not closed or
// the retry budget runs hot. Because hedged copies execute concurrently
// on several servers, enable hedging for idempotent operations only.
//
// [RetrySafe] — the default — stops further retries once a message is
// unsafe: one of its attempts has already produced a response while
// other copies are still in flight (a state hedging creates), so a
// retry could duplicate work that may yet succeed.
//
// [RetrySame] lets a retry select the same server again instead of
// excluding every server already tried.
const (
	RetryEarly = dispatch.RetryEarly
	RetrySafe  = dispatch.RetrySafe
	RetrySame  = dispatch.RetrySame
)

// RetryFlags is the retry strategy bitmask.
type RetryFlags = dispatch.RetryFlags

// Sentinel errors; match with errors.Is.
var (
	ErrTimeout            = dispatch.ErrTimeout
	ErrConnClosed         = conn.ErrConnClosed
	ErrQueueFull          = conn.ErrQueueFull
	ErrMaxInFlight        = conn.ErrMaxInFlight
	ErrBreakerOpen        = dispatch.ErrBreakerOpen
	ErrBudgetExhausted    = dispatch.ErrBudgetExhausted
	ErrNoServers          = cluster.ErrNoServers
	ErrShuttingDown       = conn.ErrShuttingDown
	ErrTypeHandledLocally = server.ErrTypeHandledLocally
	ErrNoShard            = dispatch.ErrNoShard
	ErrNotExecuted        = dispatch.ErrNotExecuted
	ErrStrictUnmarshal    = server.ErrStrictUnmarshal
	ErrDuplicateType      = server.ErrDuplicateType
	ErrMuxFrozen          = server.ErrMuxFrozen
)

// NewMux returns an empty typed-registration multiplexer.
func NewMux() *Mux { return server.NewMux() }

// PeerFrom extracts the Peer injected into every handler invocation's
// context.
func PeerFrom(ctx context.Context) (Peer, bool) { return server.PeerFrom(ctx) }

// ServerState is one row of [Client.ClusterState]: a server's
// instantaneous view — address, 1-based shard, role (master or replica
// collection membership), connection state, freeze flag — plus the
// shard's circuit-breaker state, repeated on every row of the shard.
type ServerState struct {
	cluster.ServerSnapshot

	// Breaker is the shard-level circuit breaker state (Closed /
	// Open / HalfOpen), identical for all rows of one shard.
	Breaker breaker.State
}

// ConnState is a server's connection state in [ServerState]:
// [StateNotConnected] (never connected; a failed dial shows here,
// typically with Frozen set), [StateConnecting] (dial in flight),
// [StateConnected], or [StateClosed] (the connection existed and is
// gone; the next use demand-dials).
type ConnState = cluster.ConnState

// Connection states of [ConnState].
const (
	StateNotConnected = cluster.StateNotConnected
	StateConnecting   = cluster.StateConnecting
	StateConnected    = cluster.StateConnected
	StateClosed       = cluster.StateClosed
)

// RequestNotExecuted reports whether err guarantees that the request
// was not executed: provably, no attempt of the call reached the wire.
// It is the safe-to-retry predicate for non-idempotent operations — a
// caller may re-issue a write if and only if this returns true. A
// false result means "maybe executed", not "executed".
//
// The guarantee holds (true) for: [ErrNoShard], [ErrNoServers] and
// [ErrTypeHandledLocally] failures, request marshaling errors, a
// circuit-breaker fast-fail before any attempt ([ErrBreakerOpen] with
// no attempt started), calls all of whose attempts failed before being
// written ([ErrQueueFull], [ErrMaxInFlight], [ErrShuttingDown],
// connect failures), and every [Client.Notify] failure. Errors after
// an attempt may have reached the wire — [ErrTimeout], [ErrConnClosed]
// mid-flight, or any final error of a call with a sent attempt —
// report false. When the implementation cannot prove the guarantee, it
// reports false.
func RequestNotExecuted(err error) bool {
	return err != nil && errors.Is(err, ErrNotExecuted)
}

// Sharder supplies request-carried shard routing: when the request
// type implements it and [WithShard] is absent, [Client.Call],
// [Client.Notify] and [Client.CallBatch] invoke Shard(totalShards) —
// 1-based, validated exactly like [WithShard]'s argument. totalShards
// is passed in because topology is live configuration the application
// cannot know statically; ID-based sharding is typically
// "int(r.ID)%totalShards + 1".
type Sharder interface {
	Shard(totalShards int) int
}

// ReplicaUser supplies request-carried role preference: UseReplica()
// returning true selects replica preference (with master fallback,
// unless disabled by /master-fallback) when [WithFrom] and
// [WithUseReplica] are absent.
type ReplicaUser interface {
	UseReplica() bool
}
