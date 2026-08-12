package dispatch

import (
	"sync"
	"time"
)

// budget is the sliding-window retry budget:
// per-second buckets over a rolling window counting originals and
// retries. A floor of one retry per window keeps low-volume callers
// retriable (a strict ratio would forbid the very first retry).
type budget struct {
	mu      sync.Mutex
	slots   []budgetSlot
	headSec int64
	head    int
}

type budgetSlot struct {
	origs   int
	retries int
}

func newBudget(window time.Duration) *budget {
	n := int(window / time.Second)
	if n < 1 {
		n = 1
	}

	return &budget{slots: make([]budgetSlot, n), headSec: time.Now().Unix()}
}

// rotate advances the ring to nowSec; must hold b.mu. The callers
// supply the clock so that one read per engine entry serves every
// budget operation of that call; the ring tolerates the
// resulting sub-second staleness by design.
func (b *budget) rotate(nowSec int64) {
	steps := nowSec - b.headSec
	if steps <= 0 {
		return
	}

	if steps > int64(len(b.slots)) {
		steps = int64(len(b.slots))
	}

	for range steps {
		b.head = (b.head + 1) % len(b.slots)
		b.slots[b.head] = budgetSlot{}
	}

	b.headSec = nowSec
}

func (b *budget) recordOriginal(nowSec int64) {
	b.mu.Lock()
	b.rotate(nowSec)
	b.slots[b.head].origs++
	b.mu.Unlock()
}

func (b *budget) recordRetry(nowSec int64) {
	b.mu.Lock()
	b.rotate(nowSec)
	b.slots[b.head].retries++
	b.mu.Unlock()
}

func (b *budget) totals(nowSec int64) (origs, retries int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.rotate(nowSec)

	for _, s := range b.slots {
		origs += s.origs
		retries += s.retries
	}

	return origs, retries
}

// allowRetry reports whether one more retry fits the budget.
func (b *budget) allowRetry(ratio float64, nowSec int64) bool {
	if ratio <= 0 {
		ratio = 0.5
	}

	o, r := b.totals(nowSec)

	return float64(r+1) <= ratio*float64(o)+1
}

// utilization returns retries relative to the allowance (0.0–1.0+).
func (b *budget) utilization(ratio float64, nowSec int64) float64 {
	if ratio <= 0 {
		ratio = 0.5
	}

	o, r := b.totals(nowSec)
	allowance := ratio*float64(o) + 1

	return float64(r) / allowance
}
