package iprotoconn

import (
	"log/slog"
	"time"

	iproto "github.com/adventures-team/go-iproto"

	"github.com/adventures-team/go-iprotoconn/dispatch"
	"github.com/adventures-team/go-iprotoconn/metrics"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// CallOption tunes one message. Per-call options
// override request-carried routing ([Sharder]/[ReplicaUser]), which
// overrides configuration defaults.
type CallOption func(*callOptions)

type callOptions struct {
	d        dispatch.Options
	shardSet bool
	fromSet  bool
	strict   *bool
}

// WithShard routes the message to a shard (1-based; 0 is valid only on
// single-shard clusters). When present, a [Sharder] implementation on the
// request is not consulted.
func WithShard(n int) CallOption {
	return func(o *callOptions) { o.d.Shard = n; o.shardSet = true }
}

// WithFrom sets the server role preference; without it (and without a
// [ReplicaUser] implementation on the request) the default is Master.
func WithFrom(f RolePref) CallOption {
	return func(o *callOptions) { o.d.From = f; o.fromSet = true }
}

// WithUseReplica selects replica preference for this call: replicas are
// tried first, falling back to masters during selection and retries
// unless /master-fallback is false. Equivalent to [WithFrom] with
// [Replica].
func WithUseReplica() CallOption { return WithFrom(Replica) }

// WithTimeout overrides the total request timeout (hard deadline).
func WithTimeout(d time.Duration) CallOption {
	return func(o *callOptions) { o.d.Timeout = d }
}

// WithAttemptTimeout overrides the per-attempt timeout; 0 disables it
// explicitly (attempts bounded only by the total timeout).
func WithAttemptTimeout(d time.Duration) CallOption {
	return func(o *callOptions) {
		if d <= 0 {
			o.d.AttemptTimeout = -1 // explicit disable (vs. "use config")
			return
		}

		o.d.AttemptTimeout = d
	}
}

// WithEarlyTimeout overrides the hedging trigger for this call: with
// [RetryEarly] set, a call still unanswered after this delay sends
// hedged duplicate requests to other servers (see the retry flag
// constants for the full hedging semantics).
func WithEarlyTimeout(d time.Duration) CallOption {
	return func(o *callOptions) { o.d.EarlyTimeout = d }
}

// WithMaxTries overrides the maximum send attempts.
func WithMaxTries(n int) CallOption {
	return func(o *callOptions) { o.d.MaxTries = n }
}

// WithRetryFlags overrides the retry strategy for this call, replacing
// the configured /retry-flags entirely — combine flags with the
// bitwise OR, e.g. [RetrySafe]|[RetryEarly] to keep safe-retry
// semantics while enabling hedging (see the retry flag constants).
func WithRetryFlags(f RetryFlags) CallOption {
	return func(o *callOptions) { o.d.Flags = f; o.d.FlagsSet = true }
}

// WithClassifier sets a typed response classifier: after every attempt
// whose network round-trip succeeded, the response payload is decoded
// into a fresh *Resp — exactly like a handler's request — and fn
// classifies the decoded value. Without any classifier every response
// is [OutcomeOK]. [OutcomeSoft] completes the call with the response
// and a soft [Error]; [OutcomeHard] freezes the responding server,
// feeds the circuit breaker and retries on another server, like a
// network error (see the Outcome constants).
//
// A payload that fails to decode classifies as [OutcomeHard]: a server
// answering with an undecodable response — schema drift included — is
// literally unusable from this client's perspective, so it is frozen
// and the attempt is retried elsewhere. The classifying decode runs
// once per attempt (in addition to [Client.Call]'s final decode of the
// winning payload) and ignores non-empty tails regardless of strict
// mode. A panicking fn is contained and treated as [OutcomeOK].
//
// Because tails are ignored, Resp need not be the response type passed
// to [Client.Call]: a prefix type decoding only the leading fields
// classifies at minimal cost. Protocols that encode a status in the
// first bytes of every response can classify through a status-only
// view,
//
//	type StatusPrefix struct { // decodes 4 bytes of any response
//		Err uint32
//	}
//
//	type AppResp struct { // the full type, decoded once by Call
//		Err      uint32
//		UserID   uint32
//		UserName string
//		// many more fields
//	}
//
// making the per-attempt decode a few bytes regardless of response
// size. This requires the discriminating fields to be encoded first.
//
// Use [WithClassifierRaw] when the response type is not nameable at
// the call site or to skip the per-attempt decode.
func WithClassifier[Resp any, PResp interface {
	*Resp
	iproto.Unmarshaler
}](fn func(resp *Resp) Outcome) CallOption {
	return func(o *callOptions) {
		o.d.Classifier = func(_ uint32, payload []byte) Outcome {
			resp := new(Resp)
			if _, err := PResp(resp).UnmarshalIProto(payload); err != nil {
				return OutcomeHard
			}

			return fn(resp)
		}
	}
}

// WithClassifierRaw sets the response classifier in its raw-payload
// form: fn inspects the undecoded payload of every network-successful
// attempt and returns an [Outcome], with the semantics of
// [WithClassifier].
func WithClassifierRaw(fn func(cmd uint32, payload []byte) Outcome) CallOption {
	return func(o *callOptions) { o.d.Classifier = fn }
}

// WithSoftRetry sets a typed soft-retry callback: invoked on each
// [OutcomeOK] response, decoded into a fresh *Resp like a handler's
// request; returning true re-dispatches the call after a linearly
// growing delay (counted against the try limit, shown as
// retry_type="soft" in iproto_retries_total). Useful for "accepted,
// try again later" replies. A payload that fails to decode is not
// soft-retried: the call completes and the decode error surfaces from
// [Client.Call].
func WithSoftRetry[Resp any, PResp interface {
	*Resp
	iproto.Unmarshaler
}](fn func(resp *Resp) bool) CallOption {
	return func(o *callOptions) {
		o.d.SoftRetry = func(_ uint32, payload []byte) bool {
			resp := new(Resp)
			if _, err := PResp(resp).UnmarshalIProto(payload); err != nil {
				return false
			}

			return fn(resp)
		}
	}
}

// WithSoftRetryRaw sets the soft-retry callback in its raw-payload
// form, with the semantics of [WithSoftRetry].
func WithSoftRetryRaw(fn func(cmd uint32, payload []byte) bool) CallOption {
	return func(o *callOptions) { o.d.SoftRetry = fn }
}

// WithStrictUnmarshal overrides /strict-unmarshal for this call: in
// strict mode a non-empty tail left by the response's UnmarshalIProto
// fails the call with [ErrStrictUnmarshal]; by default the tail is
// ignored.
func WithStrictUnmarshal(strict bool) CallOption {
	return func(o *callOptions) { o.strict = &strict }
}

// ClientOption tunes client construction.
type ClientOption func(*clientOptions)

type clientOptions struct {
	logger  *slog.Logger
	metrics metrics.Registry
	dialer  Dialer
	pool    wire.Pool
}

// WithLogger supplies the client's logger (used as-is, without the
// default throttling wrapper).
func WithLogger(l *slog.Logger) ClientOption {
	return func(o *clientOptions) { o.logger = l }
}

// WithMetrics supplies the metrics registry (default: metrics.Nop).
func WithMetrics(r metrics.Registry) ClientOption {
	return func(o *clientOptions) { o.metrics = r }
}

// WithDialer supplies the transport dialer (default: &net.Dialer{}).
func WithDialer(d Dialer) ClientOption {
	return func(o *clientOptions) { o.dialer = d }
}

// WithPool supplies the payload buffer pool (default: wire.NewPool()).
func WithPool(p wire.Pool) ClientOption {
	return func(o *clientOptions) { o.pool = p }
}
