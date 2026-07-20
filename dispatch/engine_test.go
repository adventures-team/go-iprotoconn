package dispatch

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/adventures-team/go-iprotoconn/breaker"
	"github.com/adventures-team/go-iprotoconn/cluster"
	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// engCfg is a controllable dispatch Config; zero fields fall back to
// test-friendly defaults (millisecond backoff, standard budget).
type engCfg struct {
	maxTries    int
	timeout     time.Duration
	attemptTO   time.Duration
	earlyTO     time.Duration
	hedgeFanout int
	flags       []string
	ratio       float64
	scope       string
}

func (c engCfg) GetMaxTries() int {
	if c.maxTries != 0 {
		return c.maxTries
	}
	return 3
}

func (c engCfg) GetRequestTimeout() time.Duration {
	if c.timeout != 0 {
		return c.timeout
	}
	return 500 * time.Millisecond
}

func (c engCfg) GetAttemptTimeout() time.Duration { return c.attemptTO }

func (c engCfg) GetEarlyTimeout() time.Duration {
	if c.earlyTO != 0 {
		return c.earlyTO
	}
	return 50 * time.Millisecond
}

func (c engCfg) GetHedgeFanout() int {
	if c.hedgeFanout != 0 {
		return c.hedgeFanout
	}
	return 2
}

func (c engCfg) GetRetryFlags() []string {
	if c.flags != nil {
		return c.flags
	}
	return []string{flagNameSafe}
}

func (engCfg) GetSoftRetryDelayMin() time.Duration { return 5 * time.Millisecond }
func (engCfg) GetSoftRetryDelayMax() time.Duration { return 15 * time.Millisecond }

func (c engCfg) GetRetryBudgetRatio() float64 {
	if c.ratio != 0 {
		return c.ratio
	}
	return 0.5
}

func (engCfg) GetRetryBudgetWindow() time.Duration { return 10 * time.Second }

func (c engCfg) GetRetryBudgetScope() string {
	if c.scope != "" {
		return c.scope
	}
	return "shard"
}

func (engCfg) GetRetryBackoffBase() time.Duration { return time.Millisecond }
func (engCfg) GetRetryBackoffMultiplier() float64 { return 2 }
func (engCfg) GetRetryBackoffCap() time.Duration  { return 10 * time.Millisecond }
func (engCfg) GetMaxBulkSize() int                { return 100 }

// brkCfg is a controllable breaker Config; the zero value never trips
// (error threshold above 100%).
type brkCfg struct {
	threshold float64
	window    int
	open      time.Duration
	probes    int
}

func (c brkCfg) GetBreakerErrorThreshold() float64 {
	if c.threshold != 0 {
		return c.threshold
	}
	return 2
}

func (c brkCfg) GetBreakerWindow() int {
	if c.window != 0 {
		return c.window
	}
	return 20
}

func (c brkCfg) GetBreakerOpenDuration() time.Duration {
	if c.open != 0 {
		return c.open
	}
	return 30 * time.Second
}

func (c brkCfg) GetBreakerProbes() int {
	if c.probes != 0 {
		return c.probes
	}
	return 1
}

type clusCfg struct{}

func (clusCfg) GetServerFreezeDuration() time.Duration  { return 50 * time.Millisecond }
func (clusCfg) GetMasterFallback() bool                 { return true }
func (clusCfg) GetConnectionWaitTimeout() time.Duration { return 300 * time.Millisecond }
func (clusCfg) GetFailOnCutoff() bool                   { return false }
func (clusCfg) GetRedialInterval() time.Duration        { return 10 * time.Millisecond }
func (clusCfg) GetRedialBackoffMultiplier() float64     { return 2 }
func (clusCfg) GetMaxRedialInterval() time.Duration     { return 50 * time.Millisecond }
func (clusCfg) GetRedialTimeout() time.Duration         { return time.Second }
func (clusCfg) GetRedialForever() bool                  { return false }
func (clusCfg) GetPreDial() bool                        { return false }

type cnCfg struct{}

func (cnCfg) GetMaxPacketSize() int                { return 1 << 20 }
func (cnCfg) GetHeaderReadTimeout() time.Duration  { return time.Second }
func (cnCfg) GetPayloadReadTimeout() time.Duration { return time.Second }
func (cnCfg) GetIdleTimeout() time.Duration        { return 0 }
func (cnCfg) GetPingInterval() time.Duration       { return 0 }
func (cnCfg) GetPingRateLimit() int                { return 1000 }
func (cnCfg) GetWriteQueueSize() int               { return 64 }
func (cnCfg) GetWriteBufferSize() int              { return 4096 }
func (cnCfg) GetWriteTimeout() time.Duration       { return time.Second }
func (cnCfg) GetMaxInFlight() int                  { return 0 }
func (cnCfg) GetShutdownTimeout() time.Duration    { return time.Second }
func (cnCfg) GetNetworkShutdownEnabled() bool      { return false }
func (cnCfg) GetConnectTimeout() time.Duration     { return 200 * time.Millisecond }

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// responder is one live iproto server for engine tests: a TCP listener
// whose connections dispatch every packet to fn. fn's second return
// says whether to respond at all; notifications are counted separately.
type responder struct {
	ln       net.Listener
	fn       func(cmd uint32, payload []byte) ([]byte, bool)
	hits     atomic.Int32
	notifies atomic.Int32
}

func startResponder(t *testing.T, fn func(cmd uint32, payload []byte) ([]byte, bool)) *responder {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	r := &responder{ln: ln, fn: fn}
	go r.acceptLoop(t)
	t.Cleanup(func() { _ = ln.Close() })

	return r
}

func (r *responder) addr() string { return r.ln.Addr().String() }

func (r *responder) acceptLoop(t *testing.T) {
	for {
		nc, err := r.ln.Accept()
		if err != nil {
			return
		}

		c := conn.New(nc, conn.Options{Config: cnCfg{}, Logger: quiet(), Role: conn.RoleAcceptor, Inbound: r})
		t.Cleanup(func() { c.Drop(nil) })
	}
}

func (r *responder) HandlePacket(_ context.Context, p wire.Packet, _ conn.PeerOps, respond func([]byte) error) {
	if respond == nil {
		r.notifies.Add(1)
		return
	}

	r.hits.Add(1)

	out, ok := r.fn(p.Type, append([]byte(nil), p.Payload...))
	if ok {
		_ = respond(out)
	}
}

func echoFn(_ uint32, p []byte) ([]byte, bool) { return p, true }
func silentFn(uint32, []byte) ([]byte, bool)   { return nil, false }

// deadAddr returns a loopback address that refuses connections.
func deadAddr(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	addr := ln.Addr().String()
	_ = ln.Close()

	return addr
}

// newTestEngine builds an engine over a cluster; each shards element is
// one shard's priority groups of master addresses.
func newTestEngine(t *testing.T, ecfg Config, bcfg breaker.Config, shards ...[][]string) *Engine {
	t.Helper()

	cl := cluster.New(cluster.Deps{ConnConfig: cnCfg{}, Config: clusCfg{}, Logger: quiet()})

	top := cluster.Topology{}
	for _, groups := range shards {
		top.Shards = append(top.Shards, cluster.ShardTopology{Masters: groups})
	}

	cl.Apply(top)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		cl.Close(ctx)
	})

	return NewEngine(cl, ecfg, bcfg, EngineOptions{Logger: quiet()})
}

func TestDoDeliversResponse(t *testing.T) {
	rsp := startResponder(t, echoFn)
	e := newTestEngine(t, engCfg{}, brkCfg{}, [][]string{{rsp.addr()}})

	got, err := e.Do(context.Background(), 7, []byte("hello"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hello" {
		t.Fatalf("got %q", got)
	}
	if n := rsp.hits.Load(); n != 1 {
		t.Fatalf("attempts = %d, want 1", n)
	}
}

func TestDoRetriesOnNextGroupAfterConnectFailure(t *testing.T) {
	rsp := startResponder(t, echoFn)
	e := newTestEngine(t, engCfg{}, brkCfg{}, [][]string{{deadAddr(t)}, {rsp.addr()}})

	got, err := e.Do(context.Background(), 7, []byte("hi"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hi" {
		t.Fatalf("got %q", got)
	}
	if n := rsp.hits.Load(); n != 1 {
		t.Fatalf("live server attempts = %d, want 1", n)
	}
}

func TestDoRetriesOnHardClassification(t *testing.T) {
	bad := startResponder(t, func(uint32, []byte) ([]byte, bool) { return []byte("bad"), true })
	good := startResponder(t, func(uint32, []byte) ([]byte, bool) { return []byte("good"), true })
	e := newTestEngine(t, engCfg{}, brkCfg{}, [][]string{{bad.addr()}, {good.addr()}})

	hardOnBad := func(_ uint32, p []byte) breaker.Outcome {
		if string(p) == "bad" {
			return breaker.OutcomeHard
		}
		return breaker.OutcomeOK
	}

	got, err := e.Do(context.Background(), 7, []byte("x"), Options{Classifier: hardOnBad})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "good" {
		t.Fatalf("got %q", got)
	}
	if bad.hits.Load() != 1 || good.hits.Load() != 1 {
		t.Fatalf("attempts = %d/%d, want 1/1", bad.hits.Load(), good.hits.Load())
	}
}

func TestDoTotalTimeout(t *testing.T) {
	rsp := startResponder(t, silentFn)
	e := newTestEngine(t, engCfg{timeout: 80 * time.Millisecond}, brkCfg{}, [][]string{{rsp.addr()}})

	start := time.Now()
	_, err := e.Do(context.Background(), 7, []byte("x"), Options{})
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("err = %v, want ErrTimeout", err)
	}

	var de *Error
	if !errors.As(err, &de) || de.Class != breaker.OutcomeNetwork {
		t.Fatalf("err = %#v, want Class network", err)
	}

	if elapsed := time.Since(start); elapsed < 60*time.Millisecond || elapsed > 400*time.Millisecond {
		t.Fatalf("elapsed = %v, want about the 80ms total timeout", elapsed)
	}
}

func TestDoAttemptTimeoutTriggersRetry(t *testing.T) {
	slow := startResponder(t, silentFn)
	fast := startResponder(t, echoFn)
	e := newTestEngine(t, engCfg{attemptTO: 40 * time.Millisecond}, brkCfg{},
		[][]string{{slow.addr()}, {fast.addr()}})

	got, err := e.Do(context.Background(), 7, []byte("hi"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "hi" {
		t.Fatalf("got %q", got)
	}
	if slow.hits.Load() != 1 || fast.hits.Load() != 1 {
		t.Fatalf("attempts = %d/%d, want 1/1", slow.hits.Load(), fast.hits.Load())
	}
}

func TestBreakerOpensAndFastFails(t *testing.T) {
	e := newTestEngine(t, engCfg{maxTries: 2, timeout: 200 * time.Millisecond},
		brkCfg{threshold: 0.5, window: 4, open: 10 * time.Second},
		[][]string{{deadAddr(t)}})

	opened := false
	for i := 0; i < 10 && !opened; i++ {
		_, err := e.Do(context.Background(), 7, []byte("x"), Options{})
		if err == nil {
			t.Fatal("Do to a dead cluster succeeded")
		}

		opened = errors.Is(err, ErrBreakerOpen)
	}

	if !opened {
		t.Fatal("breaker never opened after repeated network errors")
	}
}

// TestBudgetExhaustionNamedOnFinalError pins the ErrBudgetExhausted
// contract: with the default 0.5 budget ratio a single original allows
// one retry, so a call that still fails afterwards reports the budget —
// matchable with errors.Is — wrapped around the last attempt error.
func TestBudgetExhaustionNamedOnFinalError(t *testing.T) {
	e := newTestEngine(t, engCfg{maxTries: 5, timeout: 300 * time.Millisecond}, brkCfg{},
		[][]string{{deadAddr(t)}, {deadAddr(t)}, {deadAddr(t)}})

	_, err := e.Do(context.Background(), 7, []byte("x"), Options{})
	if !errors.Is(err, ErrBudgetExhausted) {
		t.Fatalf("err = %v, want ErrBudgetExhausted in the chain", err)
	}

	var de *Error
	if !errors.As(err, &de) || de.Class != breaker.OutcomeNetwork {
		t.Fatalf("err = %#v, want *Error with Class network", err)
	}
}

func TestHedgedRequestWinsOverSlowServer(t *testing.T) {
	slow := startResponder(t, func(uint32, []byte) ([]byte, bool) {
		time.Sleep(250 * time.Millisecond)
		return []byte("slow"), true
	})
	fast := startResponder(t, func(uint32, []byte) ([]byte, bool) { return []byte("fast"), true })
	e := newTestEngine(t,
		engCfg{flags: []string{flagNameEarly, flagNameSafe}, earlyTO: 30 * time.Millisecond, timeout: 2 * time.Second},
		brkCfg{}, [][]string{{slow.addr()}, {fast.addr()}})

	start := time.Now()

	got, err := e.Do(context.Background(), 7, []byte("x"), Options{})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "fast" {
		t.Fatalf("got %q, want the hedge's response", got)
	}
	if elapsed := time.Since(start); elapsed > 200*time.Millisecond {
		t.Fatalf("elapsed = %v, hedge did not preempt the slow primary", elapsed)
	}
}

func TestSoftOutcomeCompletesWithPayloadAndError(t *testing.T) {
	rsp := startResponder(t, func(uint32, []byte) ([]byte, bool) { return []byte{0xEE}, true })
	e := newTestEngine(t, engCfg{}, brkCfg{}, [][]string{{rsp.addr()}})

	softOnEE := func(_ uint32, p []byte) breaker.Outcome {
		if len(p) > 0 && p[0] == 0xEE {
			return breaker.OutcomeSoft
		}
		return breaker.OutcomeOK
	}

	got, err := e.Do(context.Background(), 7, []byte("x"), Options{Classifier: softOnEE})

	var de *Error
	if !errors.As(err, &de) || de.Class != breaker.OutcomeSoft {
		t.Fatalf("err = %v, want *Error with Class soft", err)
	}
	if len(got) != 1 || got[0] != 0xEE {
		t.Fatalf("payload = %x, must be delivered alongside the soft error", got)
	}
	if n := rsp.hits.Load(); n != 1 {
		t.Fatalf("attempts = %d: soft outcomes must not retry", n)
	}
}

func TestSoftRetryRepeatsUntilAccepted(t *testing.T) {
	var served atomic.Int32

	rsp := startResponder(t, func(uint32, []byte) ([]byte, bool) {
		if served.Add(1) < 3 {
			return []byte("again"), true
		}
		return []byte("done"), true
	})
	e := newTestEngine(t, engCfg{maxTries: 5}, brkCfg{}, [][]string{{rsp.addr()}})

	repeat := func(_ uint32, p []byte) bool { return string(p) == "again" }

	got, err := e.Do(context.Background(), 7, []byte("x"), Options{SoftRetry: repeat})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "done" {
		t.Fatalf("got %q", got)
	}
	if n := rsp.hits.Load(); n != 3 {
		t.Fatalf("attempts = %d, want 3", n)
	}
}

func TestNotifyDeliversOnceWithSeqZero(t *testing.T) {
	rsp := startResponder(t, silentFn)
	e := newTestEngine(t, engCfg{}, brkCfg{}, [][]string{{rsp.addr()}})

	if err := e.Notify(context.Background(), 9, []byte("evt"), Options{}); err != nil {
		t.Fatal(err)
	}

	deadline := time.Now().Add(time.Second)
	for rsp.notifies.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}

	if n := rsp.notifies.Load(); n != 1 {
		t.Fatalf("notifications = %d, want 1", n)
	}
	if n := rsp.hits.Load(); n != 0 {
		t.Fatalf("requests = %d, want 0", n)
	}
}

func TestNotifyReportsNetworkError(t *testing.T) {
	e := newTestEngine(t, engCfg{}, brkCfg{}, [][]string{{deadAddr(t)}})

	err := e.Notify(context.Background(), 9, []byte("evt"), Options{})

	var de *Error
	if !errors.As(err, &de) || de.Class != breaker.OutcomeNetwork || de.Op != opNotify {
		t.Fatalf("err = %v, want *Error{Class: network, Op: notify}", err)
	}
}

func TestShardValidation(t *testing.T) {
	e := newTestEngine(t, engCfg{}, brkCfg{},
		[][]string{{deadAddr(t)}}, [][]string{{deadAddr(t)}}) // two shards

	if _, err := e.Do(context.Background(), 7, nil, Options{}); !errors.Is(err, ErrNoShard) {
		t.Fatalf("unset shard on a 2-shard cluster: err = %v, want ErrNoShard", err)
	}

	if _, err := e.Do(context.Background(), 7, nil, Options{Shard: 3}); !errors.Is(err, ErrNoShard) {
		t.Fatalf("out-of-range shard: err = %v, want ErrNoShard", err)
	}

	if err := e.Notify(context.Background(), 7, nil, Options{Shard: -1}); !errors.Is(err, ErrNoShard) {
		t.Fatalf("negative shard: err = %v, want ErrNoShard", err)
	}
}

// TestCanTryDenialReasons pins which retry blockers surface on the
// final error: the budget and the breaker are named, the ordinary stop
// conditions (tries, deadline, Safe flag) are not.
func TestCanTryDenialReasons(t *testing.T) {
	e := newTestEngine(t, engCfg{}, brkCfg{}, [][]string{{deadAddr(t)}})
	o := Options{MaxTries: 3, Flags: RetrySafe, FlagsSet: true}
	ctx := context.Background()

	bud := newBudget(10 * time.Second)
	bud.recordOriginal()

	bcfg := brkCfg{threshold: 0.5, window: 2, open: time.Minute}
	brk := breaker.NewShardBreaker(bcfg)

	if ok, deny := e.canTry(ctx, o, 1, false, brk, bud); !ok || deny != nil {
		t.Fatalf("healthy state: (%v, %v), want (true, nil)", ok, deny)
	}

	if ok, deny := e.canTry(ctx, o, 3, false, brk, bud); ok || deny != nil {
		t.Fatalf("tries exhausted: (%v, %v), want (false, nil)", ok, deny)
	}

	expired, cancel := context.WithCancel(ctx)
	cancel()

	if ok, deny := e.canTry(expired, o, 1, false, brk, bud); ok || deny != nil {
		t.Fatalf("deadline expired: (%v, %v), want (false, nil)", ok, deny)
	}

	if ok, deny := e.canTry(ctx, o, 1, true, brk, bud); ok || deny != nil {
		t.Fatalf("unsafe with RetrySafe: (%v, %v), want (false, nil)", ok, deny)
	}

	bud.recordRetry() // 1 retry against 1 original exceeds ratio 0.5

	if ok, deny := e.canTry(ctx, o, 1, false, brk, bud); ok || !errors.Is(deny, ErrBudgetExhausted) {
		t.Fatalf("budget exhausted: (%v, %v), want (false, ErrBudgetExhausted)", ok, deny)
	}

	brk.Record(breaker.OutcomeNetwork)
	brk.Record(breaker.OutcomeNetwork)

	if brk.State() != breaker.Open {
		t.Fatal("test setup: breaker should be open")
	}

	if ok, deny := e.canTry(ctx, o, 1, false, brk, bud); ok || !errors.Is(deny, ErrBreakerOpen) {
		t.Fatalf("breaker open: (%v, %v), want (false, ErrBreakerOpen)", ok, deny)
	}
}
