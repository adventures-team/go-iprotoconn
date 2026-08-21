package dispatch

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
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
	noReplay    bool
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

func (c engCfg) GetNeverSentReplay() bool {
	return !c.noReplay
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
func (clusCfg) GetEagerDial() bool                      { return false }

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
func (cnCfg) GetCancelsEnabled() bool              { return true }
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

func startResponder(t testing.TB, fn func(cmd uint32, payload []byte) ([]byte, bool)) *responder {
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

func (r *responder) acceptLoop(t testing.TB) {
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
func deadAddr(t testing.TB) string {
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
func newTestEngine(t testing.TB, ecfg Config, bcfg breaker.Config, shards ...[][]string) *Engine {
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
	bud.recordOriginal(time.Now().Unix())

	bcfg := brkCfg{threshold: 0.5, window: 2, open: time.Minute}
	brk := breaker.NewShardBreaker(bcfg)

	if ok, deny := e.canTry(ctx, o, 1, false, brk, bud, time.Now().Unix()); !ok || deny != nil {
		t.Fatalf("healthy state: (%v, %v), want (true, nil)", ok, deny)
	}

	if ok, deny := e.canTry(ctx, o, 3, false, brk, bud, time.Now().Unix()); ok || deny != nil {
		t.Fatalf("tries exhausted: (%v, %v), want (false, nil)", ok, deny)
	}

	expired, cancel := context.WithCancel(ctx)
	cancel()

	if ok, deny := e.canTry(expired, o, 1, false, brk, bud, time.Now().Unix()); ok || deny != nil {
		t.Fatalf("deadline expired: (%v, %v), want (false, nil)", ok, deny)
	}

	if ok, deny := e.canTry(ctx, o, 1, true, brk, bud, time.Now().Unix()); ok || deny != nil {
		t.Fatalf("unsafe with RetrySafe: (%v, %v), want (false, nil)", ok, deny)
	}

	bud.recordRetry(time.Now().Unix()) // 1 retry against 1 original exceeds ratio 0.5

	if ok, deny := e.canTry(ctx, o, 1, false, brk, bud, time.Now().Unix()); ok || !errors.Is(deny, ErrBudgetExhausted) {
		t.Fatalf("budget exhausted: (%v, %v), want (false, ErrBudgetExhausted)", ok, deny)
	}

	brk.Record(breaker.OutcomeNetwork)
	brk.Record(breaker.OutcomeNetwork)

	if brk.State() != breaker.Open {
		t.Fatal("test setup: breaker should be open")
	}

	if ok, deny := e.canTry(ctx, o, 1, false, brk, bud, time.Now().Unix()); ok || !errors.Is(deny, ErrBreakerOpen) {
		t.Fatalf("breaker open: (%v, %v), want (false, ErrBreakerOpen)", ok, deny)
	}
}

// TestNotExecutedGuarantee pins the execution-guarantee marking:
// provably-unsent failures carry ErrNotExecuted, sent-class failures do
// not.
func TestNotExecutedGuarantee(t *testing.T) {
	ctx := context.Background()

	// Connect failures only: every attempt provably stayed off the wire.
	dead := newTestEngine(t, engCfg{maxTries: 2, timeout: 200 * time.Millisecond}, brkCfg{},
		[][]string{{deadAddr(t)}, {deadAddr(t)}})

	_, err := dead.Do(ctx, 7, []byte("x"), Options{})
	if !errors.Is(err, ErrNotExecuted) {
		t.Fatalf("connect-only failure: %v, want ErrNotExecuted in chain", err)
	}

	// Shard validation fails before anything is attempted.
	if _, err := dead.Do(ctx, 7, nil, Options{Shard: 9}); !errors.Is(err, ErrNotExecuted) || !errors.Is(err, ErrNoShard) {
		t.Fatalf("shard validation: %v, want ErrNotExecuted+ErrNoShard", err)
	}

	// Notification failures are always not-executed.
	if err := dead.Notify(ctx, 9, []byte("x"), Options{}); !errors.Is(err, ErrNotExecuted) {
		t.Fatalf("notify failure: %v, want ErrNotExecuted", err)
	}

	// A request that reached a silent server is maybe-executed.
	rsp := startResponder(t, silentFn)
	sent := newTestEngine(t, engCfg{timeout: 80 * time.Millisecond}, brkCfg{}, [][]string{{rsp.addr()}})

	_, err = sent.Do(ctx, 7, []byte("x"), Options{})
	if err == nil || errors.Is(err, ErrNotExecuted) {
		t.Fatalf("silent-server timeout: %v, must NOT be marked not-executed", err)
	}

	// Breaker fast-fail at entry: not executed (and still matches
	// ErrBreakerOpen).
	brk := newTestEngine(t, engCfg{maxTries: 2, timeout: 200 * time.Millisecond},
		brkCfg{threshold: 0.5, window: 4, open: 10 * time.Second}, [][]string{{deadAddr(t)}})

	for i := 0; i < 10; i++ {
		if _, err = brk.Do(ctx, 7, []byte("x"), Options{}); errors.Is(err, ErrBreakerOpen) {
			break
		}
	}

	if !errors.Is(err, ErrBreakerOpen) || !errors.Is(err, ErrNotExecuted) {
		t.Fatalf("breaker path: %v, want ErrBreakerOpen+ErrNotExecuted", err)
	}
}

// pipeDialer scripts connections for never-sent replay tests: dial i
// runs script[i] (capped at the last entry), returning the client end
// of a net.Pipe. A "dead" script entry closes the server end at dial
// time — the first write provably fails with zero bytes accepted; a
// "serve" entry attaches an echoing iproto responder to the server end.
type pipeDialer struct {
	t      *testing.T
	rsp    *responder // reused HandlePacket implementation for serving
	script []string   // "dead" | "serve"
	dials  atomic.Int32
}

// blindReadConn hides peer EOF from the reader goroutine so that only
// the writer observes a dead pipe: the never-sent classification is
// then deterministic instead of racing reader-close against
// writer-close (an external close legitimately classifies picked
// packets as sent — uncertain ⇒ sent).
type blindReadConn struct {
	net.Conn
	done chan struct{}
	once sync.Once
}

func (b *blindReadConn) Read([]byte) (int, error) {
	<-b.done
	return 0, io.EOF
}

func (b *blindReadConn) Close() error {
	b.once.Do(func() { close(b.done) })
	return b.Conn.Close()
}

// Read deadlines are absorbed too: net.Pipe deadline setters fail once
// the peer is closed, which would leak the close to the reader through
// the framing layer's SetReadDeadline calls.
func (*blindReadConn) SetReadDeadline(time.Time) error { return nil }

func (d *pipeDialer) DialContext(context.Context, string, string) (net.Conn, error) {
	i := int(d.dials.Add(1)) - 1
	if i >= len(d.script) {
		i = len(d.script) - 1
	}

	cl, srv := net.Pipe()

	switch d.script[i] {
	case "dead":
		_ = srv.Close()
		return &blindReadConn{Conn: cl, done: make(chan struct{})}, nil
	case "serve":
		c := conn.New(srv, conn.Options{Config: cnCfg{}, Logger: quiet(), Role: conn.RoleAcceptor, Inbound: d.rsp})
		d.t.Cleanup(func() { c.Drop(nil) })
	}

	return cl, nil
}

// pipeClusCfg silences the background redial (1 h interval): the
// replay tests assert exact dial counts, which must stay engine-driven.
type pipeClusCfg struct{ clusCfg }

func (pipeClusCfg) GetRedialInterval() time.Duration    { return time.Hour }
func (pipeClusCfg) GetMaxRedialInterval() time.Duration { return time.Hour }

// pipeAddrSeq keeps every pipe engine on its own address: the server
// registry deduplicates process-wide by address, so a shared name
// would leak connections and dialers between tests.
var pipeAddrSeq atomic.Int32

// newPipeEngine builds a single-shard engine whose connections come
// from the scripted dialer.
func newPipeEngine(t *testing.T, ecfg Config, script ...string) (*Engine, *pipeDialer) {
	t.Helper()

	d := &pipeDialer{t: t, script: script}
	d.rsp = &responder{fn: echoFn}

	addr := fmt.Sprintf("scripted:%d", pipeAddrSeq.Add(1))
	cl := cluster.New(cluster.Deps{Dialer: d, ConnConfig: cnCfg{}, Config: pipeClusCfg{}, Logger: quiet()})
	cl.Apply(cluster.Topology{Shards: []cluster.ShardTopology{{Masters: [][]string{{addr}}}}})
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		cl.Close(ctx)
	})

	return NewEngine(cl, ecfg, brkCfg{}, EngineOptions{Logger: quiet()}), d
}

// TestNeverSentReplayRecoversSingleTryCall pins the headline: a
// request lost to a connection recycle before reaching the wire is
// replayed once for free — even a MaxTries=1 call succeeds, with no
// server freeze and no breaker penalty.
func TestNeverSentReplayRecoversSingleTryCall(t *testing.T) {
	e, d := newPipeEngine(t, engCfg{maxTries: 1, timeout: 2 * time.Second}, "dead", "serve")

	got, err := e.Do(context.Background(), 7, []byte("hello"), Options{})
	if err != nil {
		t.Fatalf("replay must recover the call: %v", err)
	}

	if string(got) != "hello" {
		t.Fatalf("got %q", got)
	}

	if n := d.dials.Load(); n != 2 {
		t.Fatalf("dials = %d, want 2 (original + replay)", n)
	}

	if n := d.rsp.hits.Load(); n != 1 {
		t.Fatalf("server hits = %d, want 1", n)
	}

	// Penalty-free: the server must not be frozen by the recycle.
	srv, err := e.cl.Pick(1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}

	if srv.Frozen(time.Hour) {
		t.Fatal("never-sent loss must not freeze the server")
	}
}

// TestNeverSentReplayDisabled pins the /never-sent-replay=false path:
// the loss surfaces immediately, marked not-executed.
func TestNeverSentReplayDisabled(t *testing.T) {
	e, d := newPipeEngine(t, engCfg{maxTries: 1, timeout: 500 * time.Millisecond, noReplay: true}, "dead", "serve")

	_, err := e.Do(context.Background(), 7, []byte("x"), Options{})
	if err == nil {
		t.Fatal("expected failure with replay disabled")
	}

	if !errors.Is(err, conn.ErrNeverSent) || !errors.Is(err, ErrNotExecuted) {
		t.Fatalf("err = %v, want ErrNeverSent and ErrNotExecuted", err)
	}

	if n := d.dials.Load(); n != 1 {
		t.Fatalf("dials = %d, want 1", n)
	}
}

// TestNeverSentReplayHappensOnce pins the at-most-one-replay rule: a
// second never-sent loss falls through to ordinary policy (none left
// at MaxTries=1).
func TestNeverSentReplayHappensOnce(t *testing.T) {
	e, d := newPipeEngine(t, engCfg{maxTries: 1, timeout: 500 * time.Millisecond}, "dead")

	_, err := e.Do(context.Background(), 7, []byte("x"), Options{})
	if err == nil {
		t.Fatal("expected failure against always-dead pipes")
	}

	if !errors.Is(err, conn.ErrNeverSent) || !errors.Is(err, ErrNotExecuted) {
		t.Fatalf("err = %v, want ErrNeverSent and ErrNotExecuted", err)
	}

	if n := d.dials.Load(); n != 2 {
		t.Fatalf("dials = %d, want 2 (original + single replay)", n)
	}
}

// startDropResponder accepts connections, reads exactly one request,
// and closes — an established-connection loss with the request
// provably delivered (sent-class, /).
func startDropResponder(t *testing.T) string {
	t.Helper()

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}

			go func(nc net.Conn) {
				defer func() { _ = nc.Close() }()

				hdr := make([]byte, 12)
				if _, err := io.ReadFull(nc, hdr); err != nil {
					return
				}

				length := int64(binary.LittleEndian.Uint32(hdr[4:8]))
				_, _ = io.CopyN(io.Discard, nc, length)
			}(nc)
		}
	}()

	t.Cleanup(func() { _ = ln.Close() })

	return ln.Addr().String()
}

// newTestEngineTop is newTestEngine with a fully explicit topology
// (for tests that declare replicas).
func newTestEngineTop(t *testing.T, ecfg Config, bcfg breaker.Config, top cluster.Topology) *Engine {
	t.Helper()

	cl := cluster.New(cluster.Deps{ConnConfig: cnCfg{}, Config: clusCfg{}, Logger: quiet()})
	cl.Apply(top)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		cl.Close(ctx)
	})

	return NewEngine(cl, ecfg, bcfg, EngineOptions{Logger: quiet()})
}

// TestFreezePolicyPerTopology pins an established-connection
// loss freezes the server only while the topology declares no
// replicas; connect-class failures freeze in either regime.
func TestFreezePolicyPerTopology(t *testing.T) {
	ctx := context.Background()

	// (a) Masters-only: established loss keeps freezing (parity).
	dropA := startDropResponder(t)
	mastersOnly := newTestEngineTop(t, engCfg{maxTries: 1, timeout: 300 * time.Millisecond}, brkCfg{},
		cluster.Topology{Shards: []cluster.ShardTopology{{Masters: [][]string{{dropA}}}}})

	srvA, err := mastersOnly.cl.Pick(1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = mastersOnly.Do(ctx, 7, []byte("x"), Options{}); err == nil {
		t.Fatal("drop responder must fail the call")
	}

	if !srvA.Frozen(time.Hour) {
		t.Fatal("masters-only: established loss must freeze (historic behaviour)")
	}

	// (b) Replicas declared: the same loss must NOT freeze.
	dropB := startDropResponder(t)
	withReplicas := newTestEngineTop(t, engCfg{maxTries: 1, timeout: 300 * time.Millisecond}, brkCfg{},
		cluster.Topology{Shards: []cluster.ShardTopology{{
			Masters:  [][]string{{dropB}},
			Replicas: [][]string{{deadAddr(t)}},
		}}})

	srvB, err := withReplicas.cl.Pick(1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = withReplicas.Do(ctx, 7, []byte("x"), Options{}); err == nil {
		t.Fatal("drop responder must fail the call")
	}

	if srvB.Frozen(time.Hour) {
		t.Fatal("with replicas declared, an established loss must not freeze")
	}

	// (c) Connect-class failures freeze even with replicas declared.
	connectFail := newTestEngineTop(t, engCfg{maxTries: 1, timeout: 300 * time.Millisecond}, brkCfg{},
		cluster.Topology{Shards: []cluster.ShardTopology{{
			Masters:  [][]string{{deadAddr(t)}},
			Replicas: [][]string{{deadAddr(t)}},
		}}})

	srvC, err := connectFail.cl.Pick(1, 0, nil)
	if err != nil {
		t.Fatal(err)
	}

	if _, err = connectFail.Do(ctx, 7, []byte("x"), Options{}); err == nil {
		t.Fatal("dead master must fail the call")
	}

	if !srvC.Frozen(time.Hour) {
		t.Fatal("connect-class failures must freeze in every regime")
	}
}

// BenchmarkEngineDo measures the dispatch-layer allocations on the
// success path (race state, attempt goroutine, result channel).
func BenchmarkEngineDo(b *testing.B) {
	rsp := startResponder(b, echoFn)
	e := newTestEngine(b, engCfg{timeout: 2 * time.Second}, brkCfg{}, [][]string{{rsp.addr()}})
	ctx := context.Background()
	payload := []byte("benchmark")

	b.ReportAllocs()

	for b.Loop() {
		out, err := e.Do(ctx, 7, payload, Options{})
		if err != nil {
			b.Fatal(err)
		}

		e.pool.Put(out)
	}
}

// BenchmarkEngineDoParallel is the throughput view of Do.
func BenchmarkEngineDoParallel(b *testing.B) {
	rsp := startResponder(b, echoFn)
	e := newTestEngine(b, engCfg{timeout: 2 * time.Second}, brkCfg{}, [][]string{{rsp.addr()}})
	ctx := context.Background()
	payload := []byte("benchmark")

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			out, err := e.Do(ctx, 7, payload, Options{})
			if err != nil {
				b.Error(err) // Fatal is not for RunParallel goroutines
				return
			}

			e.pool.Put(out)
		}
	})
}

// TestCallCtx pins the per-call timer diet: a caller deadline at or before
// the engine budget is reused (no nested timer, same effective
// deadline); a later or absent caller deadline gets the budget timer.
func TestCallCtx(t *testing.T) {
	base := context.Background()

	ctx, cancel := callCtx(base, 100*time.Millisecond)
	defer cancel()

	if d, ok := ctx.Deadline(); !ok || time.Until(d) > 101*time.Millisecond {
		t.Fatalf("no caller deadline: want budget deadline, got %v %v", d, ok)
	}

	soon, cancelSoon := context.WithTimeout(base, 30*time.Millisecond)
	defer cancelSoon()

	ctx2, cancel2 := callCtx(soon, 100*time.Millisecond)
	defer cancel2()

	d2, ok := ctx2.Deadline()
	dSoon, _ := soon.Deadline()

	if !ok || !d2.Equal(dSoon) {
		t.Fatalf("sooner caller deadline must be reused: got %v, want %v", d2, dSoon)
	}

	// The reused context must still be independently cancellable.
	cancel2()

	if ctx2.Err() == nil {
		t.Fatal("cancel must abort the reused context")
	}

	if soon.Err() != nil {
		t.Fatal("cancelling the call context must not cancel the caller")
	}

	late, cancelLate := context.WithTimeout(base, time.Hour)
	defer cancelLate()

	ctx3, cancel3 := callCtx(late, 50*time.Millisecond)
	defer cancel3()

	if d3, ok := ctx3.Deadline(); !ok || time.Until(d3) > 51*time.Millisecond {
		t.Fatalf("later caller deadline: want budget deadline, got %v %v", d3, ok)
	}
}
