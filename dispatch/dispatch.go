// Package dispatch implements the retry and timeout engine: the total
// (hard) deadline and the optional per-attempt timeout, retries with
// exponential backoff under a sliding-window retry budget, hedged
// (speculative) requests, soft retries, and the per-shard circuit
// breakers. Every attempt is classified as OK, soft, hard, or network
// error: soft errors complete the call immediately, while hard and
// network errors freeze the server, feed the breaker, and are retried.
package dispatch

import (
	"errors"
	"fmt"
	"time"

	"github.com/adventures-team/go-iprotoconn/breaker"
	"github.com/adventures-team/go-iprotoconn/cluster"
)

// Sentinel errors, re-exported by the root package.
var (
	// ErrTimeout reports an expired total or attempt deadline.
	ErrTimeout = errors.New("iproto: request timed out")
	// ErrBreakerOpen fast-fails a request to a shard whose circuit
	// breaker is open; it also marks the final error of a call whose
	// retries the breaker cut off mid-race.
	ErrBreakerOpen = errors.New("iproto: circuit breaker open")
	// ErrBudgetExhausted marks the final error of a failed call whose
	// remaining retries the budget denied: the last attempt error is
	// wrapped so errors.Is matches both.
	ErrBudgetExhausted = errors.New("iproto: retry budget exhausted")
	// ErrNoShard reports a message with no valid shard number for a
	// multi-shard cluster: fails before selection, no
	// attempt sent, budget and breaker untouched.
	ErrNoShard = errors.New("iproto: no valid shard number")
	// ErrNotExecuted marks (wraps) errors whose call provably had no
	// attempt reach the wire: pre-dispatch failures,
	// breaker fast-fail at entry, calls all of whose attempts failed
	// before being written, and every notification send failure. When
	// uncertain, the engine does NOT mark the error.
	ErrNotExecuted = errors.New("iproto: request was not executed")
)

// RetryFlags is the retry strategy bitmask.
type RetryFlags uint8

const (
	// RetryEarly enables hedging: a call unanswered within the early
	// timeout additionally goes to up to HedgeFanout other servers of
	// the shard; the first OK or soft response wins and the losers are
	// cancelled. Hedges consume the retry budget and are suppressed
	// while the breaker is unhealthy or the budget runs hot.
	RetryEarly RetryFlags = 1 << iota
	// RetrySafe blocks retries of unsafe messages.
	RetrySafe
	// RetrySame retries on the same server before selecting a new one.
	RetrySame
)

// Has reports whether all bits of f are set.
func (r RetryFlags) Has(f RetryFlags) bool { return r&f == f }

// Retry flag names as they appear in configuration.
const (
	flagNameEarly = "early"
	flagNameSafe  = "safe"
	flagNameSame  = "same"
)

// ParseRetryFlags parses an order-insensitive flag set ("safe", "early",
// "same"); unknown names are returned for the caller to report and are
// otherwise ignored.
func ParseRetryFlags(names []string) (RetryFlags, []string) {
	var (
		flags   RetryFlags
		unknown []string
	)

	for _, n := range names {
		switch n {
		case flagNameEarly:
			flags |= RetryEarly
		case flagNameSafe:
			flags |= RetrySafe
		case flagNameSame:
			flags |= RetrySame
		case "":
		default:
			unknown = append(unknown, n)
		}
	}

	return flags, unknown
}

// Classifier inspects a response payload and returns its category.
// A nil classifier treats every response as OK.
type Classifier func(cmd uint32, payload []byte) breaker.Outcome

// Config is the engine's layer-A configuration interface, read on the
// fly.
type Config interface {
	GetMaxTries() int
	GetRequestTimeout() time.Duration // total
	GetAttemptTimeout() time.Duration // 0 = disabled
	GetEarlyTimeout() time.Duration
	GetHedgeFanout() int
	GetRetryFlags() []string
	GetSoftRetryDelayMin() time.Duration
	GetSoftRetryDelayMax() time.Duration
	GetRetryBudgetRatio() float64
	GetRetryBudgetWindow() time.Duration
	GetRetryBudgetScope() string // "shard" | "cluster"
	GetRetryBackoffBase() time.Duration
	GetRetryBackoffMultiplier() float64
	GetRetryBackoffCap() time.Duration
	GetMaxBulkSize() int
	GetNeverSentReplay() bool // one free replay of never-sent requests
}

// hedgeDisableThreshold is the retry-budget utilization at which
// hedging stops.
const hedgeDisableThreshold = 0.8

// Options are the resolved per-message options.
// Zero values fall back to configuration defaults at dispatch time;
// FlagsSet distinguishes explicit zero flags from "use config".
type Options struct {
	Shard          int // 1-based; 0 = single-shard shorthand
	From           cluster.RolePref
	MaxTries       int
	Timeout        time.Duration // total deadline
	AttemptTimeout time.Duration
	EarlyTimeout   time.Duration
	HedgeFanout    int
	Flags          RetryFlags
	FlagsSet       bool
	Classifier     Classifier
	SoftRetry      func(cmd uint32, payload []byte) bool
}

// Error is the classified call error.
type Error struct {
	Class  breaker.Outcome
	Op     string
	Server string
	Err    error
}

func (e *Error) Error() string {
	if e.Server != "" {
		return fmt.Sprintf("iproto %s %s: %v", e.Op, e.Server, e.Err)
	}

	return fmt.Sprintf("iproto %s: %v", e.Op, e.Err)
}

func (e *Error) Unwrap() error { return e.Err }

// backoffDelay returns the delay before attempt n (n ≥ 2):
// base × multiplier^(n−2), capped.
func backoffDelay(cfg Config, n int) time.Duration {
	base := cfg.GetRetryBackoffBase()
	if base <= 0 {
		base = 10 * time.Millisecond
	}

	mult := cfg.GetRetryBackoffMultiplier()
	if mult < 1 {
		mult = 5
	}

	maxDelay := cfg.GetRetryBackoffCap()
	if maxDelay <= 0 {
		maxDelay = 500 * time.Millisecond
	}

	d := float64(base)
	for i := 2; i < n; i++ {
		d *= mult
		if d >= float64(maxDelay) {
			return maxDelay
		}
	}

	if d > float64(maxDelay) {
		return maxDelay
	}

	return time.Duration(d)
}

// softDelay returns the delay before the k-th soft retry (1-based),
// growing linearly from the minimum to the maximum over the retries
// permitted by maxTries.
func softDelay(cfg Config, k, maxTries int) time.Duration {
	minD := cfg.GetSoftRetryDelayMin()

	maxD := cfg.GetSoftRetryDelayMax()
	if maxD < minD {
		maxD = minD
	}

	den := maxTries - 2
	if den < 1 {
		den = 1
	}

	num := k - 1
	if num > den {
		num = den
	}

	return minD + time.Duration(float64(maxD-minD)*float64(num)/float64(den))
}
