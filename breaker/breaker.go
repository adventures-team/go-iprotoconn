// Package breaker implements the shard-level circuit breaker: a
// rolling count-based window of request outcomes, the CLOSED → OPEN →
// HALF-OPEN state machine, and half-open probe accounting. Network and
// hard errors count toward opening the breaker; OK and soft outcomes
// do not.
package breaker

import (
	"sync"
	"time"
)

// Outcome classifies a completed request.
type Outcome uint8

const (
	OutcomeOK Outcome = iota
	OutcomeSoft
	OutcomeHard
	OutcomeNetwork
)

// IsError reports whether the outcome counts toward the breaker
// (network and hard errors do; OK and soft do not).
func (o Outcome) IsError() bool { return o == OutcomeHard || o == OutcomeNetwork }

// State is the breaker state, exported as a gauge (0/1/2).
type State int32

const (
	Closed State = iota
	Open
	HalfOpen
)

func (s State) String() string {
	switch s {
	case Closed:
		return "closed"
	case Open:
		return "open"
	case HalfOpen:
		return "half-open"
	default:
		return "unknown"
	}
}

// Config is the layer-A interface the breaker consumes, read on the fly.
type Config interface {
	GetBreakerErrorThreshold() float64
	GetBreakerWindow() int
	GetBreakerOpenDuration() time.Duration
	GetBreakerProbes() int
}

// Breaker is one shard's circuit breaker.
type Breaker interface {
	// Allow reports whether a request may be dispatched. In half-open
	// state the first GetBreakerProbes() requests become the probes;
	// everything else is fast-failed, like in the open state.
	Allow() bool
	// Record feeds a dispatched request's outcome into the window.
	// Fast-failed requests must not be recorded.
	Record(o Outcome)
	State() State
	// OnTransition registers a callback invoked (outside the lock) on
	// every state change, for logging and transition counters.
	OnTransition(func(from, to State))
}

// NewShardBreaker returns a breaker with an empty window in the closed
// state.
func NewShardBreaker(cfg Config) Breaker {
	return &shardBreaker{cfg: cfg}
}

type shardBreaker struct {
	cfg Config

	mu             sync.Mutex
	state          State
	window         []bool // ring of outcomes; true = error
	next           int    // ring cursor
	filled         int
	openUntil      time.Time
	probesIssued   int
	probeSuccesses int
	onTransition   func(from, to State)
}

func (b *shardBreaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.state
}

func (b *shardBreaker) OnTransition(f func(from, to State)) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.onTransition = f
}

func (b *shardBreaker) Allow() bool {
	b.mu.Lock()

	var notify func()

	defer func() {
		b.mu.Unlock()

		if notify != nil {
			notify()
		}
	}()

	switch b.state {
	case Closed:
		return true
	case Open:
		if time.Now().Before(b.openUntil) {
			return false
		}

		notify = b.transition(HalfOpen)

		fallthrough
	case HalfOpen:
		if b.probesIssued < b.probes() {
			b.probesIssued++
			return true
		}

		return false
	}

	return false
}

func (b *shardBreaker) Record(o Outcome) {
	b.mu.Lock()

	var notify func()

	defer func() {
		b.mu.Unlock()

		if notify != nil {
			notify()
		}
	}()

	switch b.state {
	case Closed:
		b.push(o.IsError())

		size := b.windowSize()
		if b.filled >= size && b.errorRate() >= b.cfg.GetBreakerErrorThreshold() {
			b.openUntil = time.Now().Add(b.cfg.GetBreakerOpenDuration())
			notify = b.transition(Open)
		}
	case HalfOpen:
		if o.IsError() {
			// Any probe failure reopens for another open duration.
			b.openUntil = time.Now().Add(b.cfg.GetBreakerOpenDuration())
			notify = b.transition(Open)

			return
		}

		b.probeSuccesses++
		if b.probeSuccesses >= b.probes() {
			// All probes succeeded: close and clear the window.
			b.window = nil
			b.filled = 0
			b.next = 0
			notify = b.transition(Closed)
		}
	case Open:
		// Late outcomes from requests dispatched before opening; ignored.
	}
}

// transition must be called under b.mu; the returned closure (if any)
// must be invoked after unlocking.
func (b *shardBreaker) transition(to State) func() {
	from := b.state

	b.state = to
	if to == HalfOpen {
		b.probesIssued = 0
		b.probeSuccesses = 0
	}

	if f := b.onTransition; f != nil {
		return func() { f(from, to) }
	}

	return nil
}

func (b *shardBreaker) windowSize() int {
	if n := b.cfg.GetBreakerWindow(); n > 0 {
		return n
	}

	return 20
}

func (b *shardBreaker) probes() int {
	if n := b.cfg.GetBreakerProbes(); n > 0 {
		return n
	}

	return 3
}

func (b *shardBreaker) push(isErr bool) {
	size := b.windowSize()
	if len(b.window) != size {
		// Window size changed via live config: restart accumulation.
		b.window = make([]bool, size)
		b.filled = 0
		b.next = 0
	}

	b.window[b.next] = isErr

	b.next = (b.next + 1) % size
	if b.filled < size {
		b.filled++
	}
}

func (b *shardBreaker) errorRate() float64 {
	if b.filled == 0 {
		return 0
	}

	errs := 0

	for _, e := range b.window[:b.filled] {
		if e {
			errs++
		}
	}

	return float64(errs) / float64(b.filled)
}
