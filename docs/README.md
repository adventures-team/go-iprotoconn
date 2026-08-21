[![Go Reference](https://pkg.go.dev/badge/github.com/adventures-team/go-iprotoconn.svg)](https://pkg.go.dev/github.com/adventures-team/go-iprotoconn)

# go-iprotoconn

[[_TOC_]]

## What it is

`go-iprotoconn` is a Go client/server library for the **iproto** wire
protocol. iproto exists for one purpose: minimal-overhead RPC between
internal services — caches, storages, queues, application backends —
where request rates are high, payloads are small, and the entire
protocol overhead is a fixed 12-byte header (message type, payload
length, sequence number) over a TCP or Unix stream socket. Payload
encoding is application-defined; there is no negotiation, no streams,
no headers beyond those 12 bytes.

On top of that wire format the library provides a production-grade
messaging stack:

- **Sharded cluster client** — shards with prioritized master/replica
  groups, one deduplicated connection per server, demand dialing and
  background reconnection.
- **Retry and timeout engine** — total and per-attempt timeouts,
  exponential backoff, a sliding-window retry budget, hedged
  (speculative) requests, soft retries, and per-shard circuit breakers.
- **Error classification** — application responses are classified as
  OK / soft / hard by a pluggable callback; soft errors don't trip
  breakers or retries, hard errors do.
- **Symmetric messaging** — either peer of a connection can send
  requests and notifications: servers push to connected clients through
  retainable `Peer` handles, clients receive by attaching a mux.
- **Request cancellation** — client timeouts propagate to the server as
  Cancel control messages, which cancel the handler's `context.Context`.
- **Live configuration** — parameters are read from an
  [onlineconf](https://github.com/onlineconf/onlineconf-go) Module or
  Subtree at the point of use; topology changes reconnect on the fly.
- **Observability** — Prometheus-style metrics (via
  [go-adv-metrics](https://github.com/adventures-team/go-adv-metrics)),
  `log/slog` logging with per-event throttling.

The module path is `github.com/adventures-team/go-iprotoconn`.

## Security model

The protocol assumes a **trusted internal network**. There is **no
authentication, no authorization, and no encryption** at the protocol
level: anyone who can open a TCP connection to an iproto endpoint can
issue requests. Deployments must guarantee network-level isolation
(private network / VPC, firewall rules), and untrusted traffic — web
clients, the public internet — must be terminated at a gateway that
performs authentication and admission control before anything reaches
an iproto service.

Within that trust model, the library hardens itself against
*misbehaving or misconfigured* internal peers and accidental overload
(defense in depth, all enabled by default):

- **Connection limit** — at most 1,024 accepted connections; excess
  connections are rejected immediately.
- **Per-connection rate limiting** — a token bucket (10,000 packets/s,
  burst 10,000); a connection that exceeds it is closed.
- **Staged read deadlines** — 5 s to complete a header after its first
  byte and 5 s for the payload, defeating slowloris-style trickle
  attacks; a quiet connection is governed by the idle timeout instead.
- **Payload size cap** — 1 MiB by default, checked *before* the payload
  buffer is allocated; senders enforce the same limit locally.
- **Ping rate limiting** — at most one keepalive response per second
  per connection; excess pings are dropped silently.
- **Idle reaping** — connections quiet for 150 s are closed.
- **Handler saturation policy** — when handler concurrency is
  exhausted, the server either pauses reading (TCP backpressure) or
  sheds packets, configurable.
- **Log throttling** — packet-rate anomalies (unmatched packets,
  malformed control messages) log at most one line per minute per event
  key, so an abusive peer cannot flood the logs.
- **Isolation per connection** — request tracking and cancellation are
  scoped to the connection, so one peer can never complete or cancel
  another peer's requests.
- **Panic containment** — a panic in a handler, classifier, or any
  plugged-in dependency costs at most a request or a connection, never
  the process.

## Delivery guarantees

- **Request/response is at-least-once** with retries enabled (the
  default: up to 3 attempts). A retried request may execute **more than
  once**: a network error does not prove the previous attempt was not
  delivered, hedged copies run concurrently on several servers by
  design, and cancellation is best-effort — a Cancel may arrive after
  the handler finished. Handlers for non-idempotent operations must
  either be idempotent at the application level (e.g., idempotency
  keys) or be called with retries and hedging disabled
  (`WithMaxTries(1)`), which yields **at-most-once**.
- **Notifications are best-effort at-most-once.** There is no
  acknowledgement; a notification can be lost on queue overflow or
  connection failure. The sender sees an error only for local failures
  (queue full, connection closed).
- **No exactly-once, no cross-request ordering.** Responses are
  correlated to requests by (message type, sequence number) per
  connection; concurrent requests complete in whatever order the server
  produces them.

## Simple examples

### Message types

Payload encoding is application-defined; the preferred serialization is
[go-iproto](https://github.com/adventures-team/go-iproto). Mark a struct for
`iprotogen` code generation, and give it a `Cmd() uint32` (the iproto
message type — a per-type constant):

```go
//adv:iproto:
type GetUserReq struct {
	ID uint32 `iproto:"ber"`
}

func (GetUserReq) Cmd() uint32 { return 0x11 }

//adv:iproto:
type GetUserResp struct {
	Name string
}
```

`go generate` (running `iprotogen`) produces `MarshalIProto` /
`UnmarshalIProto`. Hand-written implementations of the same two methods
work identically — the library depends only on the method shapes.

### Client

```go
module, err := onlineconf.OpenModule("my-app")
// handle err

client, err := iprotoconn.NewClient(ctx, module.Subtree("/user-service"))
// handle err
defer client.Close(context.Background())

var resp GetUserResp
err = client.Call(ctx, GetUserReq{ID: 123}, &resp, iprotoconn.WithUseReplica())
```

Shards, masters and replicas come entirely from the config source.
`WithUseReplica()` prefers replicas and falls back to masters when
replicas fail (disable with `/master-fallback = false`). A `nil`
response argument discards the payload. Per-call options include
`WithShard`, `WithFrom`, `WithTimeout`, `WithMaxTries`,
`WithRetryFlags(RetryEarly|RetrySafe|RetrySame)`, `WithClassifier` /
`WithClassifierRaw`, `WithSoftRetry` / `WithSoftRetryRaw` and
`WithStrictUnmarshal`.

Routing can also travel with the request type instead of the call site:

```go
func (r GetUserReq) Shard(totalShards int) int { return int(r.ID)%totalShards + 1 }
func (GetUserReq) UseReplica() bool            { return true }
```

### Fire-and-forget

A notification is a one-way message (sequence number 0): no response,
no retries, best-effort delivery.

```go
err = client.Notify(ctx, AuditEvent{Kind: "login", User: 123})
```

### Batches

A batch dispatches many messages, each routed independently (possibly
to different shards and servers), and waits for all of them. Results
and errors are per message.

```go
batch := []iprotoconn.BatchCall{
	{Req: GetUserReq{ID: 1}, Resp: &resp1},
	{Req: GetUserReq{ID: 2}, Resp: &resp2},
}
err = client.CallBatch(ctx, batch) // per-call errors in batch[i].Err
```

### Server

```go
mux := iprotoconn.NewMux()
iprotoconn.MustHandle(mux, func(ctx context.Context, req *GetUserReq) *GetUserResp {
	return &GetUserResp{Name: lookup(req.ID)} // nil = no response
})

srv, err := iprotoconn.NewServer(ctx, module.Subtree("/user-service/server"), mux)
// handle err
err = srv.ListenAndServe(ctx) // binds /listen; SIGTERM handling stays in the app
```

Handler registration is compile-time checked by generics: `*GetUserReq`
must implement `iproto.Unmarshaler`, `*GetUserResp` must implement
`iproto.Marshaler`, and `GetUserReq` must have `Cmd()` — a forgotten
`go generate` fails the build. `Handle` returns registration errors
(`ErrDuplicateType`, `ErrMuxFrozen`); `MustHandle` panics — the startup
idiom. There is no error return in handlers: the protocol has no wire
error channel, so failures are encoded in the response payload.

### Server push and reverse handlers

Either peer may originate messages. A server pushes notifications to a
connected client through the `Peer` handle; the client receives them by
attaching its own mux:

```go
// Server side: retain the peer, push events later.
iprotoconn.MustHandle(mux, func(ctx context.Context, req *Subscribe) *SubscribeAck {
	p, _ := iprotoconn.PeerFrom(ctx)
	registry.Add(p) // evict on <-p.Closed()
	return &SubscribeAck{OK: true}
})
// elsewhere: _ = p.Notify(ctx, Event{Kind: 7})

// Client side: receive the pushes.
events := iprotoconn.NewMux()
iprotoconn.MustHandleNotify(events, func(ctx context.Context, ev *Event) { ... })
if err := client.Handle(events); err != nil { /* handle */ }
```

A client that **only receives** — attaches a mux and never calls —
must set `/eager-dial = true`: connections are demand-dialed by
outbound messages, so a push-only client would otherwise never
connect. Attach `Handle` immediately after `NewClient`; pushes that
arrive before a mux is attached are discarded (logged as unmatched).

Message types an endpoint *serves* are disjoint from the types it
*sends* (there is no request/response flag on the wire): sending a
locally-handled type fails with `ErrTypeHandledLocally`.

## Configuration

Configuration is two-layered: protocol code consumes small `GetXXX()`
interfaces read **at the point of use**, and the concrete
implementation maps them to kebab-case onlineconf paths **relative to
the Source root** — handing a `Subtree` scopes a whole client or server
to that branch. The library never imports onlineconf-go: it declares a
structural `config.Source` interface that `*onlineconf.Module` (and
`*onlineconf.Subtree`) satisfy, so any config backend with the same
method shapes works, including plain test fakes.

Because values are read on the fly, timeout and limit changes apply
without reconnection. Topology is the exception — it is bound to
state — so it is tracked via onlineconf subscriptions: when the source
implements `Subscribe*`, server list changes are applied live
(added servers dialed, removed ones drained, changed addresses
reconnected). Without `Subscribe*`, a startup warning says the
application must be restarted to pick up new endpoints.

Topology paths (values are read with `GetStrings`: comma-separated
scalars or JSON/YAML arrays; an element containing `/` is a Unix socket
path):

```
/shards/1/masters    = "10.0.0.1:3300,10.0.0.2:3300"   # priority group 1
/shards/1/masters/2  = "10.1.0.1:3300"                 # optional lower-priority group
/shards/1/replicas   = "10.0.1.1:3300"
/masters, /replicas    # single-shard shorthand
```

Every parameter has a default; the most frequently tuned:

| Path                      | Default | Meaning                                  |
|---------------------------|---------|------------------------------------------|
| `/request-timeout`        | 500ms   | Total per-call deadline (never retried past) |
| `/attempt-timeout`        | 0 (off) | Per-attempt timeout; enables retrying hung attempts |
| `/max-tries`              | 3       | Attempts per message                     |
| `/connect-timeout`        | 200ms   | TCP/Unix dial timeout                    |
| `/idle-timeout`           | 150s    | Close quiet connections (0 disables)     |
| `/ping-interval`          | 60s     | Keepalive probes (±10% jitter)           |
| `/master-fallback`        | true    | Replica preference falls back to masters |
| `/eager-dial`             | false   | Maintain connections to topology servers; required for push-only clients |
| `/strict-unmarshal`       | false   | Fail calls on non-empty unmarshal tails  |
| `/cancels-enabled`        | true    | Emit Cancel (0xFF02) for abandoned requests; disable for legacy peers |
| `/breaker-open-duration`  | 30s     | Circuit breaker cooldown                 |
| `/listen` (server)        | —       | Listen address (`host:port` or socket path) |

Durations are `time.ParseDuration` strings. For development clusters
and docker-compose, a low-load preset avoids connection churn — pure
configuration, no code: `/idle-timeout = 0s`, `/connect-timeout = 2s`,
`/server-freeze-duration = 2s`, `/breaker-open-duration = 5s`,
`/redial-forever = true`, and read/write timeouts wide enough to
survive breakpoints.

## Metrics

The library records against a narrow `metrics.Registry` interface
(counters, histograms, callback gauges) that defaults to a no-op. The
provided adapter targets `go-adv-metrics/set`; the export lifecycle
(push/pull/hybrid Prometheus exposition) stays with the application:

```go
import (
	advmetrics "github.com/adventures-team/go-adv-metrics"
	advmetricsset "github.com/adventures-team/go-adv-metrics/set"
	"github.com/adventures-team/go-iprotoconn/metrics/adv"
)

set := advmetricsset.New()
client, err := iprotoconn.NewClient(ctx, oc,
	iprotoconn.WithMetrics(adv.NewRegistry(set)))

exp, err := advmetrics.New(oc, "my-service", set) // set implements PrometheusWriter
_ = exp.StartCtx(ctx)
defer exp.Stop()
```

Metric names and labels follow Prometheus conventions; histograms use
VictoriaMetrics `vmrange` buckets. The key series:

| Metric | Labels | What it shows |
|--------|--------|---------------|
| `iproto_packets_total`, `iproto_bytes_total` | server, direction | Wire traffic |
| `iproto_connections_closed_total` | server, reason | Closes by cause (`idle_timeout`, `ping_timeout`, `rate_limit`, `panic`, …) |
| `iproto_packets_dropped_total` | server, reason | Queue-full and `handler_saturated` drops |
| `iproto_unmatched_packets_total` | server | Discarded unmatched inbound packets |
| `iproto_speculative_waste_total` | server | Late responses discarded via tombstones |
| `iproto_cancels_sent_total` / `_received_total` | server | Cancellation traffic |
| `iproto_dials_total`, `iproto_dial_errors_total`, `iproto_wait_errors_total` | server | Connection establishment |
| `iproto_retries_total` | shard, retry_type | `regular`, `early` (hedged), `soft` |
| `iproto_circuit_breaker_state` / `_transitions_total` | shard | 0 closed / 1 open / 2 half-open |
| `iproto_active_connections` | server | Accepted connections (server side) |

Logging uses `log/slog`. The default logger writes to stderr with the
level read live from `/log-level`; packet-rate events (unmatched
packets, malformed control messages, unknown-seq cancels, …) are
throttled per `(event, server, message_type)` key to one line per
`/log-throttle-interval`, with a `suppressed=N` attribute. Every
constructor that receives no logger falls back to a shared throttled
one (warning level, one line per event key per minute), so a flood of
unhandled or unmatched packets can never generate unbounded log volume
— even in a program that configures nothing.

## Sharding and master/replica selection

Sharding is explicit: every message carries a **1-based shard number**,
supplied either at the call site (`WithShard(n)`) or by the request
type itself (a `Shard(totalShards int) int` method — `totalShards` is
passed in because topology is live and the application cannot know it).
On a single-shard cluster an unrouted message goes to the only shard;
on a multi-shard cluster it fails immediately with `ErrNoShard`, so a
forgotten routing rule is caught on the first call, not discovered as
a silently hot first shard.

Each shard has two collections — **masters** (read-write) and
**replicas** (read-only) — each an ordered list of **priority groups**.
Selection walks the preferred collections in two passes: the strict
pass skips *frozen* servers, the relaxed pass takes anything as a last
resort. Any error freezes a server for 15 s and moves it to the tail of
its groups, so traffic shifts away from failing endpoints and returns
after the freeze expires. Within a priority group the order is shuffled
once per process; load spreads across many client processes rather than
within one.

Role preference: the default is masters; `WithUseReplica()` (or a
`UseReplica() bool` method on the request) prefers replicas. By default
replica preference **falls back to masters** — during selection and
across retries — so reads keep working when read-only replicas are
down; `/master-fallback = false` restores strict replica-only routing.

Servers are deduplicated process-wide by address and reference-counted:
a server appearing in several shards (or several clients) has exactly
one connection.

## Connection lifecycle

A server's connection is dialed **on demand** when the first message is
routed to it (connect timeout 200 ms; concurrent callers share the dial
and wait up to 1 s). There is exactly one connection per server; all
requests multiplex over it, correlated by sequence numbers.

With **`/eager-dial = true`** the client instead maintains a connection
to every server referenced by the live topology: dialing starts in the
background as soon as a server enters the topology (from `NewClient`
onward), and after a drop the redial never gives up while the server
stays in the topology. Routing, selection, freezing and demand dialing
are unchanged — the key only moves *when* connections come up. It is
required for **push-only clients** (attach a mux, never send), which
otherwise never connect at all.

While established, both peers exchange **keepalive pings** every 60 s
(±10% jitter). Any received ping acknowledges an outstanding one; if no
ping arrives within twice the interval, the connection is declared dead
and closed. A quiet connection is otherwise reaped by the **idle
timeout** (150 s, reset by any packet — keepalives included, so a
healthy idle connection stays up).

**Graceful shutdown** is a two-way handshake: the initiator stops new
requests, drains in-flight work in both roles — its own unanswered
requests *and* any inbound handlers still executing, whose responses
flush ahead of the shutdown packet (up to 5 s) — then sends a Shutdown
control packet and waits for the peer's. Network-initiated shutdown is
ignored by default — shutdown is triggered by process signals. A
non-graceful close rejects all pending requests with `ErrConnClosed`.

When a connection drops unexpectedly, a **background redial** starts:
10 ms initial delay, doubling to a 5 s cap, for up to one hour (without
a deadline under `/eager-dial`). After the redial gives up, the server
is still dialed on demand by the next routed message. All of this feeds the freeze/selection machinery above,
so callers keep getting the healthiest available server.

While an endpoint is dialing (or backing off), callers by default wait
up to `/connection-wait-timeout` (1 s) for the connection — the right
trade-off for an application server, where a short wait is cheaper than
a surfaced error. Setting `/fail-on-cutoff = true` flips this to
proxy-style behaviour: requests against an offline endpoint fail
immediately with a distinct error while the dial proceeds in the
background.

## Retries, timeouts and the circuit breaker

Every call runs under two clocks: `/request-timeout` (500 ms) is the
**total hard deadline** — when it fires the call completes with
`ErrTimeout`, in-flight attempts are cancelled, and no retry happens
past it; `/attempt-timeout` (off by default) bounds a **single
attempt**, turning a hung server into a retryable error instead of
burning the whole budget. The caller's `context` deadline combines with
both.

Failures are classified: **network errors** (dial, I/O, timeouts) and
**hard errors** (the response classifier says the server is broken —
e.g., a storage failure encoded in the payload) freeze the server,
count toward the circuit breaker, and are retried on another server —
up to `/max-tries`, with exponential backoff (10 ms × 5 per attempt,
capped at 500 ms) and subject to a sliding-window **retry budget** (at
most ~50% retries relative to originals over 10 s), which prevents
retry storms. **Soft errors** (application-level outcomes like "not
found") complete the call immediately: no freeze, no breaker, no retry.
Classifiers may be typed — operating on the decoded response, like a
handler — or raw over the payload bytes; a response the typed
classifier cannot decode is a **hard** error, since schema drift makes
the server unusable from this client's perspective. The classifying
decode ignores trailing bytes, so the classifier's type may be a
*prefix* of the full response: with an application protocol that
encodes the error code first,

```go
// used as the classifier's argument: decodes 4 bytes of any response
type ClassifierResp struct {
	Err uint32
}

// used with Call: the full response, decoded once
type AppResp struct {
	Err      uint32
	UserID   uint32
	UserName string
	// many other fields
}
```

classification costs a 4-byte decode per attempt regardless of the
response size, keeping the typed form's double decoding negligible.

Two opt-in refinements: **hedging** (`RetryEarly`) sends up to two
speculative copies to other servers when no response arrives within
50 ms — first definitive answer wins, losers are cancelled — and is
automatically disabled when the breaker is unhealthy or the retry
budget runs hot. A **soft-retry callback** can re-dispatch a
*successful* response (e.g., "try again later" replies) with a linearly
growing delay; each round restarts the total clock.

The **circuit breaker** is per shard: when at least half of the last 20
outcomes are errors, it opens and all calls to that shard fast-fail
with `ErrBreakerOpen` for 30 s; then three probe requests decide —
all succeed and it closes, any failure reopens it.

When a client gives up on a request (timeout or context cancellation),
it sends a **Cancel** control message; the server cancels that
handler's `context.Context`, so abandoned work stops server-side too.
Legacy peers that predate this protocol revision may treat the unknown
control type as a protocol error and close the connection — set
`/cancels-enabled = false` for such peers to suppress the packet
(request tracking and late-response tombstones are unaffected).

## The wire protocol

Every packet is a fixed 12-byte little-endian header plus an opaque
payload:

| Offset | Size | Field           | Notes                                  |
|--------|------|-----------------|----------------------------------------|
| 0      | 4    | Message type    | Application-defined; values ≥ `0xFF00` belong to the protocol |
| 4      | 4    | Payload length  | Not counting the header                |
| 8      | 4    | Sequence number | 0 = notification / control message     |

Control messages: `0xFF00` **Ping** (keepalive), `0xFF01` **Shutdown**
(graceful-close handshake), `0xFF02` **Cancel** (payload: the 4-byte
sequence number to abort). Types `0xFF03`–`0xFFFFFFFF` are reserved:
received ones are logged (throttled) and discarded, so future protocol
revisions coexist with this one.

Sequence numbers come from a single process-wide counter starting at 1
and wrapping back to 1 (never 0); every attempt — including each retry
and each hedged copy — gets a fresh number. A response echoes the
request's type and sequence number, and is matched against the pending
requests *of that connection*; anything unmatched is logged (throttled)
and dropped. That is the entire protocol — no version negotiation, no
checksums, no compression; framing integrity rests on TCP, and the
recovery from a desynchronized stream is closing the connection.

## Architecture

One package per layer; every inter-package edge crosses an interface,
and dependencies flow strictly downward:

```
iprotoconn (root)   typed simple API: Client, generics Handle/HandleNotify,
    │               aliases + sentinel errors
    ├── dispatch    retry engine: timeouts, backoff, budget, hedging,
    │   │           soft retries, per-shard breakers
    │   ├── cluster shards, priority groups, process-wide server registry,
    │   │   │       selection (freeze, master fallback), redial, topology diffs
    │   │   └── conn    one connection: reader/writer, pending store with
    │   │       │       tombstones, keepalive, shutdown handshake, Cancel↔ctx
    │   │       └── wire    header codec, control types, sequence counter,
    │   │                   byte pool, framed reads with staged deadlines
    │   └── breaker rolling-window circuit breaker
    ├── server      acceptor, Handler/Mux/TypeSet, typed Peer, middleware,
    │               the Handler→conn.Inbound adapter (saturation policy)
    ├── config      Source (structural onlineconf subset), parameter mappers,
    │               topology parsing + subscription watcher
    ├── metrics     Registry interface (+ metrics/adv backend adapter)
    └── ilog        slog throttling, live level, hex dumps
```

Design points worth knowing before modifying it:

- **Structural interfaces at the boundaries.** `config.Source` mirrors
  onlineconf's method set; `server.Request`/`Response` spell
  go-iproto's `MarshalIProto`/`UnmarshalIProto` shapes with builtin
  types. Neither package imports the external library; the root aliases
  the names and compile-time-asserts equivalence.
- **Per-connection pending store with tombstones.** Responses match
  `(type, seq)` per connection; cancelled attempts leave tombstones so
  late responses (hedged losers, post-timeout arrivals) are discarded
  silently instead of being logged as protocol anomalies.
- **Type-space disjointness.** The wire header has no request/response
  flag and both peers' sequence counters overlap, so classification is
  deterministic only because an endpoint never *sends* a type its own
  mux *serves* — enforced at send time via the mux's `TypeSet`
  (`Serves`/`Freeze`; muxes freeze when attached).
- **Saturation policy via `Admitter`.** Inbound packets dispatch on
  per-packet goroutines (the reader must keep processing Cancels);
  the server adapter's synchronous `Admit` hook implements
  `/handler-saturation-policy`: blocking = `pause` (TCP backpressure),
  erroring = `drop` (shed with a throttled warning).
- **Ownership rules.** Inbound payload buffers are pooled and valid
  only for the duration of a handler call; outbound payloads are not
  recycled (retries and hedged copies reuse them).

## Testing

Run everything (the suite is `-race`-clean):

```sh
go test -race ./...
```

**Unit tests** live next to each package:

| Package | Coverage |
|---------|----------|
| `wire` | Header round-trip and endianness, sequence wrap skipping 0, pool size classes, framed reads with per-stage timeout errors (idle/header/payload/oversized/EOF) |
| `conn` | Request/response and notifications over `net.Pipe`, Cancel→handler-context propagation, tombstoned late responses, unmatched/reserved/malformed packet tolerance, queue-full and in-flight limits, keepalive (healthy connections stay up, dead ones close by ping timeout), idle timeout, shutdown handshake (enabled and ignored-when-disabled), drop rejecting pending calls, panic containment (a panicking handler costs one request; a panicking `Admit` closes the connection, not the process) |
| `server` | Mux registration errors and freezing, `MustHandle` panics, `Recover` middleware forwarding `TypeSet`, `RawRequest`/`RawResponse`, Peer disjointness enforcement (including the serves-all fallback), strict-unmarshal decode |
| `cluster` | Strict/relaxed selection passes with freezing, exclusion lists, master fallback on and off, topology diffs preserving shared server identities, shard validation |
| `dispatch` | Retry-flag parsing (set semantics, unknown names), backoff sequence (10/50/250/cap), soft-delay formula, budget floor and window accounting |
| `config` | Defaults and overrides for every mapper, topology parsing (shards, priority groups, shorthand), subscription watcher, nil `Watch` without `Subscribe*` |
| `ilog` | Throttling per key with `suppressed=N`, hex dump truncation |
| `metrics/adv` | Counter/gauge/histogram exposition through `WritePrometheus` |

**End-to-end tests** (`iprotoconn_test.go`) run a real client against a
real server over loopback TCP, exercising the whole stack through the
public API only:

- typed round trip and notifications (generic inference included);
- server→client push (`PeerFrom`, `client.Handle`) and the
  `ErrTypeHandledLocally` disjointness rejection;
- `Sharder`-carried routing across two shards, `WithShard` overriding
  it, and `ErrNoShard` on an unrouted multi-shard call;
- retry fallback from a dead priority group to a live one;
- circuit breaker opening on a dead server and fast-failing with a
  classified `*Error`;
- strict-unmarshal tails (ignored by default, failing per call);
- soft classification (response decoded *and* soft `*Error` returned);
- batches with per-call results, and `WithUseReplica` hitting the
  replica while the default hits the master;
- panic containment end to end: a panicking server handler (without the
  `Recover` middleware) times out one call while the server keeps
  serving, panicking classifier/soft-retry callbacks degrade gracefully,
  and a broken metrics registry fails `NewClient` with an error instead
  of a panic.

Connection-level tests use in-memory `net.Pipe` transports with short
real timers; timer-heavy logic is written to be compatible with
`testing/synctest` bubbles (no real sockets inside a bubble).
