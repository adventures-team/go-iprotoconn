package breaker

import (
	"testing"
	"time"
)

type cfg struct {
	threshold float64
	window    int
	open      time.Duration
	probes    int
}

func (c cfg) GetBreakerErrorThreshold() float64     { return c.threshold }
func (c cfg) GetBreakerWindow() int                 { return c.window }
func (c cfg) GetBreakerOpenDuration() time.Duration { return c.open }
func (c cfg) GetBreakerProbes() int                 { return c.probes }

func testCfg() cfg {
	return cfg{threshold: 0.5, window: 4, open: 30 * time.Millisecond, probes: 2}
}

func TestBreakerOpensAtThreshold(t *testing.T) {
	b := NewShardBreaker(testCfg())
	// Below minimum volume: never opens.
	b.Record(OutcomeNetwork)
	b.Record(OutcomeHard)
	b.Record(OutcomeHard)
	if b.State() != Closed {
		t.Fatal("opened before the window filled")
	}
	b.Record(OutcomeOK) // window full: 3/4 errors ≥ 50%
	if b.State() != Open {
		t.Fatal("did not open at threshold")
	}
	if b.Allow() {
		t.Fatal("open breaker allowed a request")
	}
}

func TestSoftErrorsDoNotCount(t *testing.T) {
	b := NewShardBreaker(testCfg())
	for range 8 {
		b.Record(OutcomeSoft)
	}
	if b.State() != Closed {
		t.Fatal("soft errors tripped the breaker")
	}
}

func TestHalfOpenProbesAndClose(t *testing.T) {
	b := NewShardBreaker(testCfg())
	for range 4 {
		b.Record(OutcomeNetwork)
	}
	if b.State() != Open {
		t.Fatal("not open")
	}
	time.Sleep(40 * time.Millisecond) // let the open duration expire

	if !b.Allow() { // first probe
		t.Fatal("probe 1 rejected")
	}
	if b.State() != HalfOpen {
		t.Fatal("not half-open")
	}
	if !b.Allow() { // second probe
		t.Fatal("probe 2 rejected")
	}
	if b.Allow() { // non-probe traffic fast-fails
		t.Fatal("non-probe allowed in half-open")
	}
	b.Record(OutcomeOK)
	b.Record(OutcomeSoft) // soft counts as probe success
	if b.State() != Closed {
		t.Fatal("did not close after all probes succeeded")
	}
	if !b.Allow() {
		t.Fatal("closed breaker rejected a request")
	}
}

func TestHalfOpenProbeFailureReopens(t *testing.T) {
	b := NewShardBreaker(testCfg())
	for range 4 {
		b.Record(OutcomeNetwork)
	}
	time.Sleep(40 * time.Millisecond)
	if !b.Allow() {
		t.Fatal("probe rejected")
	}
	b.Record(OutcomeHard)
	if b.State() != Open {
		t.Fatal("probe failure did not reopen")
	}
}

func TestTransitionCallback(t *testing.T) {
	b := NewShardBreaker(testCfg())
	var seen []State
	b.OnTransition(func(_, to State) { seen = append(seen, to) })
	for range 4 {
		b.Record(OutcomeNetwork)
	}
	time.Sleep(40 * time.Millisecond)
	b.Allow()
	b.Record(OutcomeOK)
	b.Allow()
	b.Record(OutcomeOK)
	want := []State{Open, HalfOpen, Closed}
	if len(seen) != len(want) {
		t.Fatalf("transitions %v, want %v", seen, want)
	}
	for i := range want {
		if seen[i] != want[i] {
			t.Fatalf("transitions %v, want %v", seen, want)
		}
	}
}
