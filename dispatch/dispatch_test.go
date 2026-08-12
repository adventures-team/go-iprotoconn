package dispatch

import (
	"testing"
	"time"
)

type dcfg map[string]any

func (d dcfg) dur(k string, def time.Duration) time.Duration {
	if v, ok := d[k]; ok {
		return v.(time.Duration)
	}
	return def
}

func (dcfg) GetMaxTries() int                    { return 3 }
func (d dcfg) GetRequestTimeout() time.Duration  { return d.dur("timeout", 500*time.Millisecond) }
func (dcfg) GetAttemptTimeout() time.Duration    { return 0 }
func (dcfg) GetEarlyTimeout() time.Duration      { return 50 * time.Millisecond }
func (dcfg) GetHedgeFanout() int                 { return 2 }
func (dcfg) GetRetryFlags() []string             { return []string{flagNameSafe} }
func (dcfg) GetSoftRetryDelayMin() time.Duration { return 100 * time.Millisecond }
func (dcfg) GetSoftRetryDelayMax() time.Duration { return 900 * time.Millisecond }
func (dcfg) GetRetryBudgetRatio() float64        { return 0.5 }
func (dcfg) GetRetryBudgetWindow() time.Duration { return 10 * time.Second }
func (dcfg) GetRetryBudgetScope() string         { return "shard" }
func (dcfg) GetRetryBackoffBase() time.Duration  { return 10 * time.Millisecond }
func (dcfg) GetRetryBackoffMultiplier() float64  { return 5 }
func (dcfg) GetRetryBackoffCap() time.Duration   { return 500 * time.Millisecond }
func (dcfg) GetMaxBulkSize() int                 { return 100 }
func (dcfg) GetNeverSentReplay() bool            { return true }

func TestParseRetryFlags(t *testing.T) {
	flags, unknown := ParseRetryFlags([]string{flagNameEarly, flagNameSafe, "bogus", flagNameEarly})
	if !flags.Has(RetryEarly) || !flags.Has(RetrySafe) || flags.Has(RetrySame) {
		t.Fatalf("flags = %b", flags)
	}
	if len(unknown) != 1 || unknown[0] != "bogus" {
		t.Fatalf("unknown = %v", unknown)
	}
	// Order-insensitive set semantics.
	f2, _ := ParseRetryFlags([]string{flagNameSafe, flagNameEarly})
	if f2 != flags {
		t.Fatal("order changed the result")
	}
}

func TestBackoffDelay(t *testing.T) {
	cfg := dcfg{}
	for n, want := range map[int]time.Duration{
		2: 10 * time.Millisecond,
		3: 50 * time.Millisecond,
		4: 250 * time.Millisecond,
		5: 500 * time.Millisecond, // capped
		6: 500 * time.Millisecond,
	} {
		if got := backoffDelay(cfg, n); got != want {
			t.Fatalf("backoff(%d) = %v, want %v", n, got, want)
		}
	}
}

func TestSoftDelay(t *testing.T) {
	cfg := dcfg{}
	// max_tries = 3: K=1 → min, K=2 → max.
	if got := softDelay(cfg, 1, 3); got != 100*time.Millisecond {
		t.Fatalf("softDelay(1) = %v", got)
	}
	if got := softDelay(cfg, 2, 3); got != 900*time.Millisecond {
		t.Fatalf("softDelay(2) = %v", got)
	}
}

func TestBudget(t *testing.T) {
	b := newBudget(10 * time.Second)
	// Floor: one retry allowed even with a single original.
	b.recordOriginal(time.Now().Unix())
	if !b.allowRetry(0.5, time.Now().Unix()) {
		t.Fatal("first retry must be allowed (floor)")
	}
	b.recordRetry(time.Now().Unix())
	// 1 original, 1 retry: next would exceed 0.5×1+1 = 1.5.
	if b.allowRetry(0.5, time.Now().Unix()) {
		t.Fatal("second retry must be denied")
	}
	for range 10 {
		b.recordOriginal(time.Now().Unix())
	}
	if !b.allowRetry(0.5, time.Now().Unix()) {
		t.Fatal("retry must be allowed after more originals")
	}
	if u := b.utilization(0.5, time.Now().Unix()); u <= 0 || u > 1 {
		t.Fatalf("utilization = %v", u)
	}
}
