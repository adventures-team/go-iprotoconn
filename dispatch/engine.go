package dispatch

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"time"

	"github.com/adventures-team/go-iprotoconn/breaker"
	"github.com/adventures-team/go-iprotoconn/cluster"
	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/internal/safe"
	"github.com/adventures-team/go-iprotoconn/metrics"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// Engine runs the dispatch state machine over a cluster. It owns the
// per-shard circuit breakers and retry budgets.
type Engine struct {
	cl   *cluster.Cluster
	cfg  Config
	bcfg breaker.Config
	log  *slog.Logger
	met  metrics.Registry
	pool wire.Pool

	mu      sync.Mutex
	shards  map[int]*shardState
	budgets map[string]*budget
}

// shardState is the lazily-created per-shard state: the circuit breaker
// plus the retry counters pre-resolved once, so recording a retry — a
// per-event operation under error storms — is one atomic add instead of
// a registry lookup with label building.
type shardState struct {
	brk          breaker.Breaker
	retryRegular metrics.Counter
	retryEarly   metrics.Counter
	retrySoft    metrics.Counter
}

// EngineOptions carries the engine's cross-cutting dependencies.
type EngineOptions struct {
	Logger  *slog.Logger
	Metrics metrics.Registry
	Pool    wire.Pool
}

// NewEngine builds an engine over cl.
func NewEngine(cl *cluster.Cluster, cfg Config, bcfg breaker.Config, o EngineOptions) *Engine {
	if o.Logger == nil {
		o.Logger = ilog.DefaultThrottled()
	}

	if o.Metrics == nil {
		o.Metrics = metrics.Nop
	}

	if o.Pool == nil {
		o.Pool = wire.NopPool
	}

	return &Engine{
		cl:      cl,
		cfg:     cfg,
		bcfg:    bcfg,
		log:     o.Logger,
		met:     o.Metrics,
		pool:    o.Pool,
		shards:  make(map[int]*shardState),
		budgets: make(map[string]*budget),
	}
}

// Pool returns the payload pool response buffers come from.
func (e *Engine) Pool() wire.Pool { return e.pool }

// MaxBulkSize returns the configured batch chunk size.
func (e *Engine) MaxBulkSize() int {
	if n := e.cfg.GetMaxBulkSize(); n > 0 {
		return n
	}

	return 100
}

func (e *Engine) shardStateFor(shard int) *shardState {
	e.mu.Lock()
	defer e.mu.Unlock()

	if ss, ok := e.shards[shard]; ok {
		return ss
	}

	b := breaker.NewShardBreaker(e.bcfg)
	shardLabel := metrics.Labels{metrics.L("shard", strconv.Itoa(shard))}
	transitions := e.met.Counter("iproto_circuit_breaker_transitions_total", shardLabel)
	e.met.GaugeFunc("iproto_circuit_breaker_state", shardLabel,
		func() float64 { return float64(b.State()) })
	log := e.log

	b.OnTransition(func(from, to breaker.State) {
		// Runs on caller goroutines: the foreign metric and log handler
		// must not panic out of Allow/Record.
		defer safe.Recover(log, "breaker transition hook", nil)

		transitions.Inc()
		log.Error("circuit breaker transition",
			ilog.Event("breaker_transition"),
			slog.Int("shard", shard),
			slog.String("from", from.String()), slog.String("to", to.String()))
	})

	ss := &shardState{
		brk:          b,
		retryRegular: e.retryMetric(shardLabel, "regular"),
		retryEarly:   e.retryMetric(shardLabel, "early"),
		retrySoft:    e.retryMetric(shardLabel, "soft"),
	}
	e.shards[shard] = ss

	return ss
}

func (e *Engine) retryMetric(shardLabel metrics.Labels, kind string) metrics.Counter {
	labels := make(metrics.Labels, 0, len(shardLabel)+1)
	labels = append(labels, shardLabel...)
	labels = append(labels, metrics.L("retry_type", kind))

	return e.met.Counter("iproto_retries_total", labels)
}

// ShardBreakerState reports the shard's circuit-breaker state for
// introspection, without creating state for untouched shards (those
// report Closed — the breaker they would get).
func (e *Engine) ShardBreakerState(shard int) breaker.State {
	e.mu.Lock()
	defer e.mu.Unlock()

	if ss, ok := e.shards[shard]; ok {
		return ss.brk.State()
	}

	return breaker.Closed
}

// replayMetric resolves the never-sent replay counter for one server;
// replays are rare events, so per-event resolution is fine.
func (e *Engine) replayMetric(addr string) metrics.Counter {
	return e.met.Counter("iproto_replays_total", metrics.Labels{metrics.L("server", addr)})
}

// scopeCluster is the cluster-wide retry budget scope value.
const scopeCluster = "cluster"

// Error.Op values.
const (
	opCall   = "call"
	opNotify = "notify"
)

// notExecuted marks err with the not-executed guarantee: the
// call provably had no attempt reach the wire.
func notExecuted(err error) error {
	return fmt.Errorf("%w: %w", ErrNotExecuted, err)
}

// shouldFreeze decides the server-freeze policy per failure class
// : connect-class failures and hard application errors always
// freeze; an established-connection loss freezes only while the live
// topology declares no replicas — with replicas present, a keep-alive
// recycle must not demote a healthy server, and the circuit breaker
// guards against repeated losses.
func (e *Engine) shouldFreeze(r attemptResult) bool {
	if r.out == breaker.OutcomeHard || r.connectFail {
		return true
	}

	return !e.cl.HasReplicas()
}

// sentToWire reports whether an attempt that failed with err may have
// reached the wire. Pre-enqueue conn failures provably did not; when
// uncertain, the answer is true (uncertain ⇒ maybe executed).
func sentToWire(err error) bool {
	return !errors.Is(err, conn.ErrNeverSent) &&
		!errors.Is(err, conn.ErrQueueFull) &&
		!errors.Is(err, conn.ErrMaxInFlight) &&
		!errors.Is(err, conn.ErrShuttingDown)
}

func (e *Engine) budgetFor(shard int) *budget {
	key := scopeCluster
	if e.cfg.GetRetryBudgetScope() != scopeCluster {
		key = "shard:" + strconv.Itoa(shard)
	}

	e.mu.Lock()
	defer e.mu.Unlock()

	if b, ok := e.budgets[key]; ok {
		return b
	}

	b := newBudget(e.cfg.GetRetryBudgetWindow())
	e.budgets[key] = b

	return b
}

// resolve fills zero option fields from configuration.
func (e *Engine) resolve(o Options) Options {
	if o.MaxTries <= 0 {
		if o.MaxTries = e.cfg.GetMaxTries(); o.MaxTries <= 0 {
			o.MaxTries = 3
		}
	}

	if o.Timeout <= 0 {
		if o.Timeout = e.cfg.GetRequestTimeout(); o.Timeout <= 0 {
			o.Timeout = 500 * time.Millisecond
		}
	}

	if o.AttemptTimeout < 0 {
		o.AttemptTimeout = 0
	} else if o.AttemptTimeout == 0 {
		o.AttemptTimeout = e.cfg.GetAttemptTimeout()
	}

	if o.EarlyTimeout <= 0 {
		o.EarlyTimeout = e.cfg.GetEarlyTimeout()
	}

	if o.HedgeFanout <= 0 {
		if o.HedgeFanout = e.cfg.GetHedgeFanout(); o.HedgeFanout <= 0 {
			o.HedgeFanout = 2
		}
	}

	if !o.FlagsSet {
		flags, unknown := ParseRetryFlags(e.cfg.GetRetryFlags())
		for _, u := range unknown {
			e.log.Error("unknown retry flag ignored",
				ilog.Event("unknown_retry_flag"), slog.String("flag", u))
		}

		o.Flags = flags
	}

	return o
}

// shardFor validates the shard number: 0 is the
// single-shard shorthand, invalid on multi-shard clusters.
func (e *Engine) shardFor(o Options) (int, error) {
	count := e.cl.ShardCount()
	if count == 0 {
		return 0, fmt.Errorf("%w: no shards configured", cluster.ErrNoServers)
	}

	if o.Shard == 0 {
		if count == 1 {
			return 1, nil
		}

		return 0, fmt.Errorf("%w: shard not set on a %d-shard cluster", ErrNoShard, count)
	}

	if o.Shard < 1 || o.Shard > count {
		return 0, fmt.Errorf("%w: shard %d out of range 1..%d", ErrNoShard, o.Shard, count)
	}

	return o.Shard, nil
}

// Notify sends a fire-and-forget message: one attempt, no retries.
func (e *Engine) Notify(ctx context.Context, cmd uint32, payload []byte, o Options) error {
	o = e.resolve(o)

	shard, err := e.shardFor(o)
	if err != nil {
		return notExecuted(err)
	}

	brk := e.shardStateFor(shard).brk
	if !brk.Allow() {
		return &Error{Class: breaker.OutcomeNetwork, Op: opNotify, Err: notExecuted(ErrBreakerOpen)}
	}

	e.budgetFor(shard).recordOriginal(time.Now().Unix())

	srv, err := e.cl.Pick(shard, o.From, nil)
	if err != nil {
		brk.Record(breaker.OutcomeNetwork)
		return &Error{Class: breaker.OutcomeNetwork, Op: opNotify, Err: notExecuted(err)}
	}

	cn, err := srv.Conn(ctx)
	if err != nil {
		srv.MarkError() // connect-class: always freezes
		brk.Record(breaker.OutcomeNetwork)

		return &Error{Class: breaker.OutcomeNetwork, Op: opNotify, Server: srv.Addr(), Err: notExecuted(err)}
	}

	// A notification failure is always not-executed: enqueue is the
	// send, and a failed enqueue leaves nothing on the wire.
	err = cn.Notify(ctx, cmd, payload)
	if err != nil && errors.Is(err, conn.ErrNeverSent) && e.cfg.GetNeverSentReplay() {
		// One free replay: nothing reached the wire, and the
		// demand dial below reconnects to the same server.
		e.replayMetric(srv.Addr()).Inc()
		e.log.DebugContext(ctx, "replaying never-sent notification",
			ilog.MsgType(cmd), slog.String("server", srv.Addr()))

		if cn, err = srv.Conn(ctx); err == nil {
			err = cn.Notify(ctx, cmd, payload)
		}
	}

	if err != nil {
		// A never-sent loss carries no health penalty: the
		// connection recycled under us, nothing more. Other losses are
		// established-loss-class: they feed the breaker, and freeze
		// only while the topology has no replicas.
		if !errors.Is(err, conn.ErrNeverSent) {
			if !e.cl.HasReplicas() {
				srv.MarkError()
			}

			brk.Record(breaker.OutcomeNetwork)
		}

		return &Error{Class: breaker.OutcomeNetwork, Op: opNotify, Server: srv.Addr(), Err: notExecuted(err)}
	}

	brk.Record(breaker.OutcomeOK)

	return nil
}

// Do dispatches one message: initial attempt,
// retries with backoff under can_try, hedging on the early timeout,
// soft retries on OK responses. It returns the winning payload (owned
// by the caller, from the engine pool) and, for soft/hard failures, a
// classified *Error.
func (e *Engine) Do(ctx context.Context, cmd uint32, payload []byte, o Options) ([]byte, error) {
	o = e.resolve(o)

	shard, err := e.shardFor(o)
	if err != nil {
		return nil, notExecuted(err)
	}

	ss := e.shardStateFor(shard)
	if !ss.brk.Allow() {
		// Fast fail: no attempt, no budget consumption.
		return nil, &Error{Class: breaker.OutcomeNetwork, Op: opCall, Err: notExecuted(ErrBreakerOpen)}
	}

	bud := e.budgetFor(shard)
	bud.recordOriginal(time.Now().Unix())

	tries := 0
	softK := 0

	for {
		out, resPayload, resErr := e.race(ctx, cmd, payload, o, shard, ss, bud, &tries)
		if out == breaker.OutcomeOK && resErr == nil && o.SoftRetry != nil &&
			tries < o.MaxTries && e.wantSoftRetry(o.SoftRetry, cmd, resPayload) {
			// Soft retry: counts toward max tries, does
			// not consume the budget, restarts the total-timeout clock.
			softK++

			if resPayload != nil {
				e.pool.Put(resPayload)
			}

			ss.retrySoft.Inc()

			delay := softDelay(e.cfg, softK, o.MaxTries)
			e.log.WarnContext(ctx, "soft retry scheduled", ilog.Event("soft_retry"),
				ilog.MsgType(cmd), slog.Duration("delay", delay))

			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return nil, &Error{Class: breaker.OutcomeNetwork, Op: opCall,
					Err: fmt.Errorf("%w: %w", ErrTimeout, ctx.Err())}
			}

			continue
		}

		return resPayload, resErr
	}
}

type attemptResult struct {
	payload     []byte
	out         breaker.Outcome
	err         error
	srv         *cluster.Server
	sent        bool // the attempt may have reached the wire
	neverSent   bool // connection lost with the request provably unsent
	connectFail bool // no connection could be established (connect-class)
}

// raceState is one round of the dispatch state machine: an initial
// attempt, optional hedged copies on the early
// timeout, and error retries with backoff, until a definitive response
// (OK or soft error) wins or nothing remains to wait for.
type raceState struct {
	e       *Engine
	o       Options
	cmd     uint32
	payload []byte
	shard   int
	ss      *shardState
	bud     *budget
	tries   *int
	total   context.Context
	cancel  context.CancelFunc
	results chan attemptResult

	exclude     []*cluster.Server
	outstanding int
	gotResponse bool
	unsafe      bool
	anySent     bool // some attempt may have reached the wire
	replayed    bool // the one free never-sent replay was used
}

func (e *Engine) race(ctx context.Context, cmd uint32, payload []byte, o Options,
	shard int, ss *shardState, bud *budget, tries *int) (breaker.Outcome, []byte, error) {
	total, cancel := callCtx(ctx, o.Timeout)
	defer cancel()

	st := &raceState{
		e: e, o: o, cmd: cmd, payload: payload, shard: shard,
		ss: ss, bud: bud, tries: tries, total: total, cancel: cancel,
		results: make(chan attemptResult, o.MaxTries+o.HedgeFanout+2),
	}

	*tries++
	if err := st.launch(); err != nil {
		*tries--

		return breaker.OutcomeNetwork, nil,
			&Error{Class: breaker.OutcomeNetwork, Op: opCall, Err: notExecuted(err)}
	}

	// Hedging trigger: once per message, gated on the
	// breaker being closed and budget utilization below the threshold.
	var earlyCh <-chan time.Time

	if o.Flags.Has(RetryEarly) && o.EarlyTimeout > 0 &&
		ss.brk.State() == breaker.Closed &&
		bud.utilization(e.cfg.GetRetryBudgetRatio(), time.Now().Unix()) < hedgeDisableThreshold {
		t := time.NewTimer(o.EarlyTimeout)
		defer t.Stop()

		earlyCh = t.C
	}

	for {
		select {
		case <-earlyCh:
			earlyCh = nil

			st.hedge()
		case r := <-st.results:
			if out, payload, done, err := st.onResult(r); done {
				return out, payload, err
			}
		case <-total.Done():
			return st.onTimeout(ctx)
		}
	}
}

// callCtx returns the round's total-deadline context. A caller whose
// own deadline is at or before the engine budget keeps its context
// under a plain cancel — the effective deadline min(caller, budget)
// is unchanged and no second runtime timer is created. The
// cancel is load-bearing either way: it aborts losing attempts.
func callCtx(ctx context.Context, budget time.Duration) (context.Context, context.CancelFunc) {
	if budget > 0 {
		if d, ok := ctx.Deadline(); ok && time.Until(d) <= budget {
			return context.WithCancel(ctx)
		}
	}

	return context.WithTimeout(ctx, budget)
}

// launch picks a server and starts one attempt.
func (st *raceState) launch() error {
	srv, err := st.e.cl.Pick(st.shard, st.o.From, st.exclude)
	if err != nil {
		return err
	}

	if !st.o.Flags.Has(RetrySame) {
		st.exclude = append(st.exclude, srv)
	}

	st.outstanding++

	go st.e.attempt(st.total, st.cmd, st.payload, st.o, srv, st.results)

	return nil
}

// hedge sends up to HedgeFanout speculative copies.
func (st *raceState) hedge() {
	if st.gotResponse {
		return
	}

	nowSec := time.Now().Unix()

	for i := 0; i < st.o.HedgeFanout && *st.tries < st.o.MaxTries+st.o.HedgeFanout; i++ {
		if !st.bud.allowRetry(st.e.cfg.GetRetryBudgetRatio(), nowSec) {
			return
		}

		if err := st.launch(); err != nil {
			return
		}

		*st.tries++

		st.bud.recordRetry(nowSec)
		st.ss.retryEarly.Inc()
		st.e.log.WarnContext(st.total, "hedged request sent", ilog.Event("hedged"), ilog.MsgType(st.cmd))
	}
}

// tryReplay performs the one free never-sent replay: the same
// server (the loss was most likely a keep-alive recycle; the demand
// dial reconnects), outside every retry accounting — no try counted,
// no budget consumed, no backoff, Safe-flag state ignored.
func (st *raceState) tryReplay(r attemptResult) bool {
	if st.replayed || r.srv == nil || st.total.Err() != nil || !st.e.cfg.GetNeverSentReplay() {
		return false
	}

	st.replayed = true
	st.outstanding++
	st.e.replayMetric(r.srv.Addr()).Inc()
	st.e.log.DebugContext(st.total, "replaying never-sent request",
		ilog.MsgType(st.cmd), slog.String("server", r.srv.Addr()))

	go st.e.attempt(st.total, st.cmd, st.payload, st.o, r.srv, st.results)

	return true
}

// onResult consumes one attempt outcome; done reports that the race is
// decided.
func (st *raceState) onResult(r attemptResult) (breaker.Outcome, []byte, bool, error) {
	st.outstanding--
	st.gotResponse = true
	st.anySent = st.anySent || r.sent

	if st.outstanding > 0 {
		st.unsafe = true // a response arrived while others are in flight
	}

	switch r.out {
	case breaker.OutcomeOK:
		st.cancel() // cancels remaining attempts → Cancel messages
		st.ss.brk.Record(breaker.OutcomeOK)

		return breaker.OutcomeOK, r.payload, true, nil
	case breaker.OutcomeSoft:
		st.cancel()
		st.ss.brk.Record(breaker.OutcomeSoft)

		return breaker.OutcomeSoft, r.payload, true,
			&Error{Class: breaker.OutcomeSoft, Op: opCall, Server: serverAddr(r.srv),
				Err: errors.New("soft error (classified by response classifier)")}
	default:
		return st.onFailure(r)
	}
}

// onFailure handles a hard or network error: freeze, record, retry
// under can_try, or finish when nothing remains in flight. A denial by
// the budget or the breaker is named on the returned error, so callers
// can match [ErrBudgetExhausted]/[ErrBreakerOpen] with [errors.Is].
func (st *raceState) onFailure(r attemptResult) (breaker.Outcome, []byte, bool, error) {
	if r.neverSent && st.tryReplay(r) {
		return 0, nil, false, nil
	}

	if !r.neverSent {
		// A never-sent loss carries no health penalty. Every
		// other failure feeds the breaker; whether it also freezes the
		// server depends on its class and the topology.
		if r.srv != nil && st.e.shouldFreeze(r) {
			r.srv.MarkError() // freeze + move to tail
		}

		st.ss.brk.Record(r.out)
	}

	addr := serverAddr(r.srv)
	lastErr := &Error{Class: r.out, Op: opCall, Server: addr, Err: r.err}

	ok, deny := st.e.canTry(st.total, st.o, *st.tries, st.unsafe, st.ss.brk, st.bud, time.Now().Unix())
	if ok && st.e.sleepBackoff(st.total, *st.tries+1) {
		if err := st.launch(); err == nil {
			*st.tries++

			st.bud.recordRetry(time.Now().Unix())
			st.ss.retryRegular.Inc()
			st.e.log.WarnContext(st.total, "retrying after error", ilog.Event("retry"),
				ilog.MsgType(st.cmd), slog.String("server", addr), slog.Any("err", r.err))

			return 0, nil, false, nil
		}
	}

	if st.outstanding == 0 {
		if deny != nil {
			lastErr.Err = fmt.Errorf("%w; last attempt: %w", deny, r.err)
		}

		if !st.anySent {
			// Every attempt provably failed before the wire.
			lastErr.Err = notExecuted(lastErr.Err)
		}

		return lastErr.Class, nil, true, lastErr
	}
	// Otherwise wait: a still-pending attempt may yet succeed
	// — or the total deadline fires.
	return 0, nil, false, nil
}

// onTimeout finishes the race on total timeout or caller cancellation:
// all in-flight attempts are cancelled, never retried.
func (st *raceState) onTimeout(caller context.Context) (breaker.Outcome, []byte, error) {
	st.ss.brk.Record(breaker.OutcomeNetwork)

	err := st.total.Err()
	if caller.Err() != nil {
		err = caller.Err()
	}

	wrapped := fmt.Errorf("%w: %w", ErrTimeout, err)
	if !st.anySent && st.outstanding == 0 {
		// No attempt reached the wire and none is still trying.
		wrapped = notExecuted(wrapped)
	}

	return breaker.OutcomeNetwork, nil,
		&Error{Class: breaker.OutcomeNetwork, Op: opCall, Err: wrapped}
}

func serverAddr(srv *cluster.Server) string {
	if srv == nil {
		return ""
	}

	return srv.Addr()
}

// canTry reports whether another attempt may be launched: tries left,
// total deadline not expired, retry budget available, not blocked by
// the Safe flag in the unsafe state, and the breaker not open. When the
// answer is no, deny carries the blocker worth naming on the final
// error — [ErrBudgetExhausted] or [ErrBreakerOpen]; the ordinary stop
// conditions (tries, deadline, Safe) leave deny nil because the last
// attempt error already tells that story.
func (e *Engine) canTry(total context.Context, o Options, tries int, unsafe bool,
	brk breaker.Breaker, bud *budget, nowSec int64) (ok bool, deny error) {
	if tries >= o.MaxTries {
		return false, nil
	}

	if total.Err() != nil {
		return false, nil
	}

	if o.Flags.Has(RetrySafe) && unsafe {
		return false, nil
	}

	if brk.State() == breaker.Open {
		return false, ErrBreakerOpen
	}

	if !bud.allowRetry(e.cfg.GetRetryBudgetRatio(), nowSec) {
		return false, ErrBudgetExhausted
	}

	return true, nil
}

// sleepBackoff waits the exponential backoff before attempt n; false
// when the total deadline expires first.
func (e *Engine) sleepBackoff(total context.Context, n int) bool {
	d := backoffDelay(e.cfg, n)
	if d <= 0 {
		return true
	}

	select {
	case <-time.After(d):
		return true
	case <-total.Done():
		return false
	}
}

// attempt runs one send attempt against one server. A panic (foreign
// dialer, classifier, pool) is contained and reported as a
// network-error result so the retry engine proceeds instead of hanging
// until the total timeout.
func (e *Engine) attempt(ctx context.Context, cmd uint32, payload []byte, o Options,
	srv *cluster.Server, results chan<- attemptResult) {
	delivered := false
	send := func(r attemptResult) {
		delivered = true

		results <- r
	}

	defer func() {
		r := recover()
		if r == nil {
			return
		}

		safe.Log(e.log, "dispatch attempt", r)

		if !delivered {
			// A panic mid-attempt cannot prove the request stayed off
			// the wire: classify as sent (uncertain ⇒ sent).
			send(attemptResult{out: breaker.OutcomeNetwork, err: safe.Err(r), srv: srv, sent: true})
		}
	}()

	cn, err := srv.Conn(ctx)
	if err != nil {
		// Connect failure: nothing was sent.
		send(attemptResult{out: breaker.OutcomeNetwork, err: err, srv: srv, sent: false, connectFail: true})
		return
	}

	actx := ctx

	if o.AttemptTimeout > 0 {
		var cancel context.CancelFunc

		actx, cancel = context.WithTimeout(ctx, o.AttemptTimeout)
		defer cancel()
	}

	resp, err := cn.Invoke(actx, cmd, payload)
	if err != nil {
		send(attemptResult{out: breaker.OutcomeNetwork, err: err, srv: srv,
			sent: sentToWire(err), neverSent: errors.Is(err, conn.ErrNeverSent)})

		return
	}

	out := e.classify(o.Classifier, cmd, resp)
	if out == breaker.OutcomeHard {
		send(attemptResult{out: out, srv: srv, sent: true,
			err: errors.New("hard error (classified by response classifier)")})
		e.pool.Put(resp)

		return
	}

	send(attemptResult{payload: resp, out: out, srv: srv, sent: true})
}

// classify runs the user classifier, containing panics: a panicking
// classifier is treated like an absent one — the response is OK
// — and logged.
func (e *Engine) classify(cl Classifier, cmd uint32, payload []byte) (out breaker.Outcome) {
	if cl == nil {
		return breaker.OutcomeOK
	}

	// On panic the named result keeps its zero value, which is
	// OutcomeOK — exactly the absent-classifier default.
	defer safe.Recover(e.log, "response classifier", nil)

	return cl(cmd, payload)
}

// wantSoftRetry runs the user soft-retry callback, containing panics:
// a panicking callback means no soft retry.
func (e *Engine) wantSoftRetry(fn func(uint32, []byte) bool, cmd uint32, payload []byte) (want bool) {
	defer safe.Recover(e.log, "soft-retry callback", nil)
	return fn(cmd, payload)
}
