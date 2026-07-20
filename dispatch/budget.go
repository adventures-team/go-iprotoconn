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

// rotate advances the ring to the current second; must hold b.mu.
func (b *budget) rotate() {
	now := time.Now().Unix()

	steps := now - b.headSec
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

	b.headSec = now
}

func (b *budget) recordOriginal() {
	b.mu.Lock()
	b.rotate()
	b.slots[b.head].origs++
	b.mu.Unlock()
}

func (b *budget) recordRetry() {
	b.mu.Lock()
	b.rotate()
	b.slots[b.head].retries++
	b.mu.Unlock()
}

func (b *budget) totals() (origs, retries int) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.rotate()

	for _, s := range b.slots {
		origs += s.origs
		retries += s.retries
	}

	return origs, retries
}

// allowRetry reports whether one more retry fits the budget.
func (b *budget) allowRetry(ratio float64) bool {
	if ratio <= 0 {
		ratio = 0.5
	}

	o, r := b.totals()

	return float64(r+1) <= ratio*float64(o)+1
}

// utilization returns retries relative to the allowance (0.0–1.0+).
func (b *budget) utilization(ratio float64) float64 {
	if ratio <= 0 {
		ratio = 0.5
	}

	o, r := b.totals()
	allowance := ratio*float64(o) + 1

	return float64(r) / allowance
}
