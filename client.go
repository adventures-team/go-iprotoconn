package iprotoconn

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/adventures-team/go-iprotoconn/cluster"
	"github.com/adventures-team/go-iprotoconn/config"
	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/dispatch"
	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/internal/safe"
	"github.com/adventures-team/go-iprotoconn/metrics"
	"github.com/adventures-team/go-iprotoconn/server"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// Client is the sharded cluster client. Shards, masters
// and replicas come entirely from the [ConfigSource]; parameters are read
// on the fly and topology changes are applied live when the source is
// Subscribable.
type Client struct {
	src    config.Source
	cl     *cluster.Cluster
	eng    *dispatch.Engine
	log    *slog.Logger
	pool   wire.Pool
	strict func() bool

	inbound  *clientInbound
	attached atomic.Bool

	stopWatch context.CancelFunc
	watchDone chan struct{}
}

// NewClient builds a client over cfg (an onlineconf Module or Subtree,
// or any [ConfigSource]). ctx bounds the background machinery (topology
// watcher); cancelling it is equivalent to Close with immediate drop.
func NewClient(ctx context.Context, cfg ConfigSource, opts ...ClientOption) (*Client, error) {
	if cfg == nil {
		return nil, errors.New("iproto: nil config source")
	}

	var o clientOptions
	for _, opt := range opts {
		opt(&o)
	}

	logger := o.logger
	if logger == nil {
		logCfg := config.ForLog(cfg)
		logger = slog.New(ilog.Throttle(ilog.Default(logCfg).Handler(), logCfg))
	}

	if o.metrics == nil {
		o.metrics = metrics.Nop
	}

	if o.pool == nil {
		o.pool = wire.NewPool()
	}

	c := &Client{
		src:    cfg,
		log:    logger,
		pool:   o.pool,
		strict: config.StrictUnmarshal(cfg),
	}
	c.inbound = &clientInbound{log: logger}

	c.cl = cluster.New(cluster.Deps{
		Dialer:     o.dialer,
		ConnConfig: config.ForConn(cfg),
		Config:     config.ForCluster(cfg),
		Metrics:    o.metrics,
		Logger:     logger,
		Pool:       o.pool,
		Inbound:    c.inbound,
	})
	c.eng = dispatch.NewEngine(c.cl, config.ForDispatch(cfg), config.ForBreaker(cfg),
		dispatch.EngineOptions{Logger: logger, Metrics: o.metrics, Pool: o.pool})

	tp := config.NewTopologyProvider(cfg)

	top, err := tp.Topology()
	if err != nil {
		return nil, err
	}
	// The initial Apply exercises foreign code (metrics registry,
	// config source) on the caller's goroutine: a broken dependency
	// fails construction with an error, not a panic.
	if !safe.Call(logger, "initial topology apply", func() { c.cl.Apply(top) }) {
		return nil, errors.New("iproto: initial topology apply panicked (see log)")
	}

	wctx, cancel := context.WithCancel(context.WithoutCancel(ctx))
	c.stopWatch = cancel
	c.watchDone = make(chan struct{})

	ch := tp.Watch(wctx)
	if ch == nil {
		// No Subscribe* capability: hot reconnect omitted.
		logger.WarnContext(ctx, "config source is not subscribable: hot reconnect disabled; "+
			"restart the application to use new server endpoints")
		close(c.watchDone)
	} else {
		go func() {
			defer close(c.watchDone)
			defer safe.Recover(logger, "topology watcher", nil)

			for top := range ch {
				logger.WarnContext(wctx, "applying new topology", slog.Int("shards", len(top.Shards)))
				// A panicking Apply (foreign metrics registry, dialer)
				// skips this update but keeps the watcher alive.
				safe.Call(logger, "topology apply", func() { c.cl.Apply(top) })
			}
		}()
	}

	if ctx.Done() != nil {
		go func() {
			defer safe.Recover(logger, "client shutdown watcher", nil)

			select {
			case <-ctx.Done():
				c.dropAll()
			case <-wctx.Done():
			}
		}()
	}

	return c, nil
}

// Handle attaches the handler for peer-initiated requests and
// notifications — server pushes — on all of this client's connections.
// Attach once, during initialization; a second attach returns an error.
// Attaching freezes the handler's TypeSet, and the message types it
// serves become unsendable through this client ([ErrTypeHandledLocally]).
func (c *Client) Handle(h Handler) error {
	if h == nil {
		return errors.New("iproto: nil handler")
	}

	if !c.attached.CompareAndSwap(false, true) {
		return errors.New("iproto: handler already attached")
	}

	if ts, ok := h.(server.TypeSet); ok {
		ts.Freeze()
	}

	if m, ok := h.(*Mux); ok {
		m.SetLogger(c.log)
	}

	c.inbound.attach(server.NewInbound(server.InboundOptions{
		Handler:         h,
		Pool:            c.pool,
		Logger:          c.log,
		StrictUnmarshal: c.strict,
		DropOnly:        true, // client connections are always dual-use
	}))
	c.inbound.setTypes(h)

	return nil
}

// Call issues one request-response message and decodes the winning
// payload into resp; a nil resp discards the payload. Routing follows
// per-call options, then request-carried routing ([Sharder],
// [ReplicaUser]), then configuration defaults. A response classified
// [OutcomeSoft] still decodes into resp and returns an [Error] with
// Class [OutcomeSoft]; hard and network failures are retried per the
// retry configuration before an [Error] is returned. A non-empty
// decode tail is ignored unless strict mode is on ([WithStrictUnmarshal]
// or /strict-unmarshal).
func (c *Client) Call(ctx context.Context, req Request, resp Response, opts ...CallOption) error {
	co := c.resolveOptions(req, opts)
	if err := c.checkDisjoint(req.Cmd()); err != nil {
		return fmt.Errorf("%w: %w", ErrNotExecuted, err)
	}

	payload, err := req.MarshalIProto(nil)
	if err != nil {
		return fmt.Errorf("%w: marshal request 0x%X: %w", ErrNotExecuted, req.Cmd(), err)
	}

	respPayload, callErr := c.eng.Do(ctx, req.Cmd(), payload, co.d)
	if respPayload != nil {
		defer c.pool.Put(respPayload)

		if resp != nil {
			rest, uerr := resp.UnmarshalIProto(respPayload)
			if uerr != nil {
				return fmt.Errorf("iproto: unmarshal response 0x%X: %w", req.Cmd(), uerr)
			}

			strict := c.strict()
			if co.strict != nil {
				strict = *co.strict
			}

			if strict && len(rest) != 0 {
				return fmt.Errorf("%w: %d bytes", ErrStrictUnmarshal, len(rest))
			}
		}
	}

	return callErr
}

// Notify sends a fire-and-forget message.
func (c *Client) Notify(ctx context.Context, req Request, opts ...CallOption) error {
	co := c.resolveOptions(req, opts)
	if err := c.checkDisjoint(req.Cmd()); err != nil {
		return fmt.Errorf("%w: %w", ErrNotExecuted, err)
	}

	payload, err := req.MarshalIProto(nil)
	if err != nil {
		return fmt.Errorf("%w: marshal request 0x%X: %w", ErrNotExecuted, req.Cmd(), err)
	}

	return c.eng.Notify(ctx, req.Cmd(), payload, co.d)
}

// BatchCall is one message of a batch.
//
// Every message routes independently: through request-carried routing
// ([Sharder], [ReplicaUser]) or per-message Opts, the requests of one
// batch may target different shards and different servers. Messages
// run in parallel within a chunk of at most /max-bulk-size (100 by
// default); chunks run sequentially, so no more than one chunk of the
// batch is in flight at a time.
type BatchCall struct {
	// Req is the request to send. It may implement [Sharder] and
	// [ReplicaUser] to carry its own routing.
	Req Request
	// Resp receives the decoded response; nil discards the payload.
	Resp Response
	// Opts apply to this message only, overriding the batch-level
	// options passed to [Client.CallBatch], which in turn override
	// configuration defaults.
	Opts []CallOption
	// Err is this message's outcome, set by [Client.CallBatch]: nil,
	// a classified [Error], or a sentinel such as [ErrTimeout].
	Err error
}

// CallBatch dispatches the batch in sequential chunks of at most
// /max-bulk-size messages; within a chunk every message runs
// concurrently, each routed independently (see [BatchCall]). Per-message
// outcomes land in [BatchCall].Err; CallBatch itself returns a context
// error only when the batch deadline or cancellation interrupts
// processing.
func (c *Client) CallBatch(ctx context.Context, batch []BatchCall, opts ...CallOption) error {
	chunk := c.eng.MaxBulkSize()
	for start := 0; start < len(batch); start += chunk {
		end := min(start+chunk, len(batch))
		if err := ctx.Err(); err != nil {
			for i := start; i < len(batch); i++ {
				batch[i].Err = fmt.Errorf("%w: %w", ErrTimeout, err)
			}

			return err
		}

		var wg sync.WaitGroup
		for i := start; i < end; i++ {
			wg.Add(1)

			go func(bc *BatchCall) {
				defer wg.Done()

				all := make([]CallOption, 0, len(opts)+len(bc.Opts))
				all = append(all, opts...)
				all = append(all, bc.Opts...)
				bc.Err = c.Call(ctx, bc.Req, bc.Resp, all...)
			}(&batch[i])
		}

		wg.Wait()
	}

	return ctx.Err()
}

// ClusterState returns an instantaneous, side-effect-free snapshot of
// every server in the live topology: one [ServerState] row per server,
// in selection order, with the shard's circuit-breaker state repeated
// on each row. It never triggers a dial; rows are individually
// consistent but not synchronized with each other. Intended for
// health endpoints and diagnostics — the metrics registry remains the
// monitoring surface.
func (c *Client) ClusterState() []ServerState {
	snap := c.cl.Snapshot()

	out := make([]ServerState, len(snap))
	for i, row := range snap {
		out[i] = ServerState{ServerSnapshot: row, Breaker: c.eng.ShardBreakerState(row.Shard)}
	}

	return out
}

// Close gracefully drains: topology watcher stopped, every server
// released with a shutdown handshake on its connection.
func (c *Client) Close(ctx context.Context) error {
	c.stopWatch()
	<-c.watchDone
	c.cl.Close(ctx)

	return nil
}

func (c *Client) dropAll() {
	c.stopWatch()
	c.cl.Close(context.Background())
}

// resolveOptions merges call options over request-carried routing
// ([Sharder] / [ReplicaUser]).
func (c *Client) resolveOptions(req Request, opts []CallOption) callOptions {
	var co callOptions
	for _, opt := range opts {
		opt(&co)
	}

	if !co.shardSet {
		if s, ok := req.(Sharder); ok {
			co.d.Shard = s.Shard(c.cl.ShardCount())
		}
	}

	if !co.fromSet {
		if r, ok := req.(ReplicaUser); ok && r.UseReplica() {
			co.d.From = Replica
		}
	}

	return co
}

// checkDisjoint enforces type-space disjointness for cluster calls: a
// message type served by the client's own attached handler cannot be
// sent.
func (c *Client) checkDisjoint(cmd uint32) error {
	if !c.attached.Load() {
		return nil
	}

	if c.inbound.serves(cmd) {
		return fmt.Errorf("%w: 0x%X", ErrTypeHandledLocally, cmd)
	}

	return nil
}

// clientInbound forwards peer-initiated packets to the attached handler
// once one exists; before that it replicates the unmatched treatment
// (throttled log, discard).
type clientInbound struct {
	log   *slog.Logger
	inner atomic.Pointer[conn.Inbound]
	types atomic.Pointer[server.TypeSet]
}

func (ci *clientInbound) attach(ib conn.Inbound) {
	ci.inner.Store(&ib)
}

func (ci *clientInbound) setTypes(h Handler) {
	if ts, ok := h.(server.TypeSet); ok {
		ci.types.Store(&ts)
	} else {
		// Handler without TypeSet: treated as serving every type,
		// blocking all outbound sends.
		var all server.TypeSet = servesAll{}
		ci.types.Store(&all)
	}
}

func (ci *clientInbound) serves(cmd uint32) bool {
	ts := ci.types.Load()
	if ts == nil {
		return false
	}

	return (*ts).Serves(cmd)
}

func (ci *clientInbound) HandlePacket(ctx context.Context, p wire.Packet, po conn.PeerOps, respond func([]byte) error) {
	if ib := ci.inner.Load(); ib != nil {
		(*ib).HandlePacket(ctx, p, po, respond)
		return
	}

	ci.log.ErrorContext(ctx, "unmatched inbound packet discarded (no handler attached)",
		ilog.Event("unmatched"), ilog.MsgType(p.Type))
}

type servesAll struct{}

func (servesAll) Serves(uint32) bool { return true }
func (servesAll) Freeze()            {}
