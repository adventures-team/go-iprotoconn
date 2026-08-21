package iprotoconn

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"strconv"
	"strings"

	"sync/atomic"
	"testing"
	"time"

	"github.com/adventures-team/go-iprotoconn/breaker"
	"github.com/adventures-team/go-iprotoconn/config"
	"github.com/adventures-team/go-iprotoconn/conn"

	"github.com/adventures-team/go-iprotoconn/metrics"
	"github.com/adventures-team/go-iprotoconn/server"
)

// ---- test message types (hand-written iproto codecs) ----

type EchoReq struct{ ID uint32 }

func (EchoReq) Cmd() uint32 { return 0x11 }
func (r EchoReq) MarshalIProto(b []byte) ([]byte, error) {
	return binary.LittleEndian.AppendUint32(b, r.ID), nil
}
func (r *EchoReq) UnmarshalIProto(b []byte) ([]byte, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("short payload: %d", len(b))
	}
	r.ID = binary.LittleEndian.Uint32(b)
	return b[4:], nil
}

type EchoResp struct{ ID uint32 }

func (EchoResp) Cmd() uint32 { return 0x11 }
func (r EchoResp) MarshalIProto(b []byte) ([]byte, error) {
	return binary.LittleEndian.AppendUint32(b, r.ID), nil
}
func (r *EchoResp) UnmarshalIProto(b []byte) ([]byte, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("short payload: %d", len(b))
	}
	r.ID = binary.LittleEndian.Uint32(b)
	return b[4:], nil
}

// ShardedReq carries its own routing.
type ShardedReq struct{ ID uint32 }

func (ShardedReq) Cmd() uint32 { return 0x12 }
func (r ShardedReq) MarshalIProto(b []byte) ([]byte, error) {
	return binary.LittleEndian.AppendUint32(b, r.ID), nil
}
func (r *ShardedReq) UnmarshalIProto(b []byte) ([]byte, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("short payload: %d", len(b))
	}
	r.ID = binary.LittleEndian.Uint32(b)
	return b[4:], nil
}
func (r ShardedReq) Shard(totalShards int) int { return int(r.ID)%totalShards + 1 }

type Subscribe struct{ ID uint32 }

func (Subscribe) Cmd() uint32 { return 0x13 }
func (r Subscribe) MarshalIProto(b []byte) ([]byte, error) {
	return binary.LittleEndian.AppendUint32(b, r.ID), nil
}
func (r *Subscribe) UnmarshalIProto(b []byte) ([]byte, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("short payload: %d", len(b))
	}
	r.ID = binary.LittleEndian.Uint32(b)
	return b[4:], nil
}

type Event struct{ Kind uint32 }

func (Event) Cmd() uint32 { return 0x21 }
func (r Event) MarshalIProto(b []byte) ([]byte, error) {
	return binary.LittleEndian.AppendUint32(b, r.Kind), nil
}
func (r *Event) UnmarshalIProto(b []byte) ([]byte, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("short payload: %d", len(b))
	}
	r.Kind = binary.LittleEndian.Uint32(b)
	return b[4:], nil
}

// ---- fake onlineconf-shaped source ----

type fakeSource map[string]string

func (f fakeSource) GetString(p, d string) string {
	if v, ok := f[p]; ok {
		return v
	}
	return d
}
func (f fakeSource) GetStringIfExists(p string) (string, bool) { v, ok := f[p]; return v, ok }
func (f fakeSource) GetInt(p string, d int) int {
	if v, ok := f[p]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return d
}
func (f fakeSource) GetBool(p string, d bool) bool {
	if v, ok := f[p]; ok {
		return v == "true" || v == "1"
	}
	return d
}
func (f fakeSource) GetDuration(p string, d time.Duration) time.Duration {
	if v, ok := f[p]; ok {
		if dur, err := time.ParseDuration(v); err == nil {
			return dur
		}
	}
	return d
}
func (f fakeSource) GetFloat(p string, d float64) float64 {
	if v, ok := f[p]; ok {
		if x, err := strconv.ParseFloat(v, 64); err == nil {
			return x
		}
	}
	return d
}
func (f fakeSource) GetStrings(p string, d []string) []string {
	if v, ok := f[p]; ok {
		if v == "" {
			return nil
		}
		parts := strings.Split(v, ",")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		return parts
	}
	return d
}

// ---- helpers ----

func quiet() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func startServer(t testing.TB, mux *Mux) string {
	t.Helper()
	return startServerCfg(t, mux, fakeSource{})
}

func startServerCfg(t testing.TB, mux *Mux, src fakeSource) string {
	t.Helper()
	srv, err := NewServer(context.Background(), src, mux, WithLogger(quiet()))
	if err != nil {
		t.Fatal(err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Serve(ctx, ln) }()
	t.Cleanup(func() {
		sctx, scancel := context.WithTimeout(context.Background(), time.Second)
		defer scancel()
		_ = srv.Shutdown(sctx)
		cancel()
		<-done
	})
	return ln.Addr().String()
}

func mkClient(t testing.TB, cfg fakeSource) *Client {
	t.Helper()
	if _, ok := cfg["/request-timeout"]; !ok {
		cfg["/request-timeout"] = "2s"
	}
	c, err := NewClient(context.Background(), cfg, WithLogger(quiet()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = c.Close(ctx)
	})
	return c
}

// deadAddr reserves an address that refuses connections.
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

// ---- tests ----

func TestE2ERoundTrip(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID + 1}
	})
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr})

	var resp EchoResp
	if err := client.Call(context.Background(), EchoReq{ID: 123}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 124 {
		t.Fatalf("resp.ID = %d", resp.ID)
	}
	// Notification path.
	if err := client.Notify(context.Background(), EchoReq{ID: 7}); err != nil {
		t.Fatal(err)
	}
}

func TestE2EServerPushAndDisjointness(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(ctx context.Context, req *Subscribe) *EchoResp {
		p, ok := PeerFrom(ctx)
		if !ok {
			t.Error("no peer in handler context")
			return nil
		}
		go func() { _ = p.Notify(context.Background(), Event{Kind: req.ID}) }()
		return &EchoResp{ID: 1}
	})
	addr := startServer(t, mux)

	events := make(chan uint32, 1)
	clientMux := NewMux()
	MustHandleNotify(clientMux, func(_ context.Context, ev *Event) {
		events <- ev.Kind
	})

	client := mkClient(t, fakeSource{"/masters": addr})
	if err := client.Handle(clientMux); err != nil {
		t.Fatal(err)
	}
	if err := client.Handle(clientMux); err == nil {
		t.Fatal("second attach must fail")
	}

	var resp EchoResp
	if err := client.Call(context.Background(), Subscribe{ID: 42}, &resp); err != nil {
		t.Fatal(err)
	}
	select {
	case kind := <-events:
		if kind != 42 {
			t.Fatalf("event kind = %d", kind)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("server push not received")
	}

	// Disjointness: Event is served by the client's own mux.
	if err := client.Notify(context.Background(), Event{Kind: 1}); !errors.Is(err, ErrTypeHandledLocally) {
		t.Fatalf("want ErrTypeHandledLocally, got %v", err)
	}
}

func TestE2EShardRoutingAndErrNoShard(t *testing.T) {
	makeShardServer := func(offset uint32) string {
		mux := NewMux()
		MustHandle(mux, func(_ context.Context, req *ShardedReq) *EchoResp {
			return &EchoResp{ID: req.ID + offset}
		})
		return startServer(t, mux)
	}
	a1 := makeShardServer(1000)
	a2 := makeShardServer(2000)

	client := mkClient(t, fakeSource{
		"/shards/1/masters": a1,
		"/shards/2/masters": a2,
	})

	// Sharder routing: ID 0 → shard 1, ID 1 → shard 2.
	var resp EchoResp
	if err := client.Call(context.Background(), ShardedReq{ID: 0}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 1000 {
		t.Fatalf("shard 1: resp = %d", resp.ID)
	}
	if err := client.Call(context.Background(), ShardedReq{ID: 1}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 2001 {
		t.Fatalf("shard 2: resp = %d", resp.ID)
	}

	// WithShard overrides the Sharder (its Shard method result is unused).
	if err := client.Call(context.Background(), ShardedReq{ID: 1}, &resp, WithShard(1)); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 1001 {
		t.Fatalf("WithShard(1): resp = %d", resp.ID)
	}

	// No shard on a multi-shard cluster: immediate ErrNoShard.
	if err := client.Call(context.Background(), EchoReq{ID: 1}, nil); !errors.Is(err, ErrNoShard) {
		t.Fatalf("want ErrNoShard, got %v", err)
	}
}

func TestE2ERetryFallsBackToSecondPriorityGroup(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID}
	})
	live := startServer(t, mux)
	dead := deadAddr(t)

	// Priority group 1 is dead; group 2 is alive. The first attempt
	// fails, freezes the dead server, and the retry reaches group 2.
	client := mkClient(t, fakeSource{
		"/masters":   dead,
		"/masters/2": live,
	})
	var resp EchoResp
	if err := client.Call(context.Background(), EchoReq{ID: 5}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 5 {
		t.Fatalf("resp = %d", resp.ID)
	}
}

func TestE2EBreakerFastFail(t *testing.T) {
	client := mkClient(t, fakeSource{
		"/masters":         deadAddr(t),
		"/max-tries":       "1",
		"/breaker-window":  "2",
		"/request-timeout": "300ms",
	})
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		err := client.Call(context.Background(), EchoReq{ID: 1}, nil)
		if err == nil {
			t.Fatal("call to a dead server succeeded")
		}
		if errors.Is(err, ErrBreakerOpen) {
			var e *Error
			if !errors.As(err, &e) || e.Class != OutcomeNetwork {
				t.Fatalf("breaker error not classified: %v", err)
			}
			return
		}
	}
	t.Fatal("breaker never opened")
}

func TestE2EStrictUnmarshal(t *testing.T) {
	mux := NewMux()
	// Raw handler responding with a 1-byte tail after the uint32.
	mux.MustHandle(0x33, server.HandlerFunc(
		func(_ context.Context, _ *Incoming, w server.ResponseWriter) {
			out := binary.LittleEndian.AppendUint32(nil, 9)
			out = append(out, 0xFF)
			_ = w.WriteResponse(out)
		}))
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr})

	req := server.RawRequest(0x33, nil)
	var resp EchoResp
	// Default: tail ignored.
	if err := client.Call(context.Background(), req, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 9 {
		t.Fatalf("resp = %d", resp.ID)
	}
	// Strict per call: tail fails the call.
	err := client.Call(context.Background(), req, &resp, WithStrictUnmarshal(true))
	if !errors.Is(err, ErrStrictUnmarshal) {
		t.Fatalf("want ErrStrictUnmarshal, got %v", err)
	}
}

func TestE2ESoftClassification(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID}
	})
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr})

	classifier := func(resp *EchoResp) Outcome {
		if resp.ID == 42 {
			return OutcomeSoft
		}
		return OutcomeOK
	}
	// The raw form sees the undecoded payload.
	rawClassifier := func(_ uint32, payload []byte) Outcome {
		if len(payload) >= 4 && binary.LittleEndian.Uint32(payload) == 42 {
			return OutcomeSoft
		}
		return OutcomeOK
	}
	var resp EchoResp
	if err := client.Call(context.Background(), EchoReq{ID: 41}, &resp,
		WithClassifier(classifier)); err != nil {
		t.Fatal(err)
	}
	if err := client.Call(context.Background(), EchoReq{ID: 41}, &resp,
		WithClassifierRaw(rawClassifier)); err != nil {
		t.Fatal(err)
	}
	err := client.Call(context.Background(), EchoReq{ID: 42}, &resp, WithClassifier(classifier))
	var e *Error
	if !errors.As(err, &e) || e.Class != OutcomeSoft {
		t.Fatalf("want soft *Error, got %v", err)
	}
	if resp.ID != 42 {
		t.Fatal("soft error must still decode the response payload")
	}
}

func TestE2EBatch(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID * 2}
	})
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr})

	batch := make([]BatchCall, 5)
	resps := make([]EchoResp, 5)
	for i := range batch {
		batch[i] = BatchCall{Req: EchoReq{ID: uint32(i)}, Resp: &resps[i]}
	}
	if err := client.CallBatch(context.Background(), batch); err != nil {
		t.Fatal(err)
	}
	for i := range batch {
		if batch[i].Err != nil {
			t.Fatalf("batch[%d]: %v", i, batch[i].Err)
		}
		if resps[i].ID != uint32(i*2) {
			t.Fatalf("batch[%d] = %d", i, resps[i].ID)
		}
	}
}

func TestE2EUseReplica(t *testing.T) {
	makeServer := func(offset uint32) string {
		mux := NewMux()
		MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
			return &EchoResp{ID: req.ID + offset}
		})
		return startServer(t, mux)
	}
	master := makeServer(1000)
	replica := makeServer(2000)
	client := mkClient(t, fakeSource{"/masters": master, "/replicas": replica})

	var resp EchoResp
	if err := client.Call(context.Background(), EchoReq{ID: 1}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 1001 {
		t.Fatalf("default must hit the master, got %d", resp.ID)
	}
	if err := client.Call(context.Background(), EchoReq{ID: 1}, &resp, WithUseReplica()); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 2001 {
		t.Fatalf("WithUseReplica must hit the replica, got %d", resp.ID)
	}
}

func TestE2EPanickingHandlerServerSurvives(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(_ context.Context, _ *Subscribe) *EchoResp {
		panic("handler bug") // no Recover middleware: the library must contain it
	})
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID}
	})
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr, "/max-tries": "1"})

	// The panicking handler sends no response: the call times out.
	err := client.Call(context.Background(), Subscribe{ID: 1}, nil, WithTimeout(200*time.Millisecond))
	if !errors.Is(err, ErrTimeout) {
		t.Fatalf("want ErrTimeout, got %v", err)
	}
	// The server (and even the same connection) keeps serving.
	var resp EchoResp
	if err := client.Call(context.Background(), EchoReq{ID: 5}, &resp); err != nil {
		t.Fatal(err)
	}
	if resp.ID != 5 {
		t.Fatalf("resp = %d", resp.ID)
	}
}

func TestE2EPanickingClassifierTreatedOK(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID}
	})
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr})

	var resp EchoResp
	err := client.Call(context.Background(), EchoReq{ID: 9}, &resp,
		WithClassifier(func(_ *EchoResp) Outcome { panic("classifier bug") }))
	if err != nil {
		t.Fatalf("panicking classifier must degrade to OK: %v", err)
	}
	if resp.ID != 9 {
		t.Fatalf("resp = %d", resp.ID)
	}
}

func TestE2EPanickingSoftRetryNoRetry(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID}
	})
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr})

	var resp EchoResp
	err := client.Call(context.Background(), EchoReq{ID: 3}, &resp,
		WithSoftRetry(func(_ *EchoResp) bool { panic("soft-retry bug") }))
	if err != nil || resp.ID != 3 {
		t.Fatalf("panicking soft-retry callback: %v, resp=%d", err, resp.ID)
	}
}

type panickyRegistry struct{}

func (panickyRegistry) Counter(string, metrics.Labels) metrics.Counter { panic("registry bug") }
func (panickyRegistry) Histogram(string, metrics.Labels) metrics.Histogram {
	panic("registry bug")
}
func (panickyRegistry) GaugeFunc(string, metrics.Labels, func() float64) { panic("registry bug") }

func TestE2EPanickingMetricsRegistryFailsConstruction(t *testing.T) {
	_, err := NewClient(context.Background(), fakeSource{"/masters": "127.0.0.1:1"},
		WithLogger(quiet()), WithMetrics(panickyRegistry{}))
	if err == nil {
		t.Fatal("NewClient must return an error, not panic, with a broken registry")
	}
}

func TestE2ETypedClassifierDecodeFailureIsHard(t *testing.T) {
	mux := NewMux()
	// A raw handler answering with a 2-byte payload that EchoResp cannot
	// decode — schema drift from the client's point of view.
	mux.MustHandle(0x34, server.HandlerFunc(
		func(_ context.Context, _ *Incoming, w server.ResponseWriter) {
			_ = w.WriteResponse([]byte{0xDE, 0xAD})
		}))
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr, "/max-tries": "2"})

	var resp EchoResp
	err := client.Call(context.Background(), server.RawRequest(0x34, nil), &resp,
		WithClassifier(func(_ *EchoResp) Outcome { return OutcomeOK }))
	var e *Error
	if !errors.As(err, &e) || e.Class != OutcomeHard {
		t.Fatalf("undecodable response must classify as a hard error, got %v", err)
	}
}

func TestE2ETypedSoftRetry(t *testing.T) {
	mux := NewMux()

	var calls atomic.Uint32

	MustHandle(mux, func(_ context.Context, _ *EchoReq) *EchoResp {
		// First response says "not ready" (1), the next says "done" (2).
		if calls.Add(1) == 1 {
			return &EchoResp{ID: 1}
		}
		return &EchoResp{ID: 2}
	})
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{
		"/masters":              addr,
		"/soft-retry-delay-min": "10ms",
		"/soft-retry-delay-max": "20ms",
	})

	var resp EchoResp
	err := client.Call(context.Background(), EchoReq{ID: 7}, &resp,
		WithSoftRetry(func(r *EchoResp) bool { return r.ID == 1 }))
	if err != nil {
		t.Fatal(err)
	}
	if resp.ID != 2 {
		t.Fatalf("soft retry did not re-dispatch: resp.ID = %d", resp.ID)
	}
}

// StatusPrefix decodes only the leading status field of any response
// whose protocol encodes the error code first — the prefix-classifier
// pattern enabled by tail-ignoring classifier decodes.
type StatusPrefix struct{ Err uint32 }

func (StatusPrefix) Cmd() uint32 { return 0x35 }

func (p *StatusPrefix) UnmarshalIProto(b []byte) ([]byte, error) {
	if len(b) < 4 {
		return nil, fmt.Errorf("short payload: %d", len(b))
	}
	p.Err = binary.LittleEndian.Uint32(b)
	return b[4:], nil
}

func TestE2EPrefixClassifier(t *testing.T) {
	mux := NewMux()
	// The full response: 4-byte status followed by an 8-byte body.
	mux.MustHandle(0x35, server.HandlerFunc(
		func(_ context.Context, in *Incoming, w server.ResponseWriter) {
			out := binary.LittleEndian.AppendUint32(nil, binary.LittleEndian.Uint32(in.Payload))
			out = append(out, "12345678"...)
			_ = w.WriteResponse(out)
		}))
	addr := startServer(t, mux)
	client := mkClient(t, fakeSource{"/masters": addr})

	classifier := func(p *StatusPrefix) Outcome {
		if p.Err != 0 {
			return OutcomeSoft
		}
		return OutcomeOK
	}

	var full server.RawResponse
	if err := client.Call(context.Background(), server.RawRequest(0x35, binary.LittleEndian.AppendUint32(nil, 0)),
		&full, WithClassifier(classifier)); err != nil {
		t.Fatal(err)
	}
	if len(full) != 12 {
		t.Fatalf("full response length = %d", len(full))
	}

	err := client.Call(context.Background(), server.RawRequest(0x35, binary.LittleEndian.AppendUint32(nil, 7)),
		&full, WithClassifier(classifier))
	var e *Error
	if !errors.As(err, &e) || e.Class != OutcomeSoft {
		t.Fatalf("prefix classifier must see the status: %v", err)
	}
}

// TestRequestNotExecuted pins the root-level safe-to-retry predicate.
func TestRequestNotExecuted(t *testing.T) {
	if RequestNotExecuted(nil) {
		t.Fatal("nil error must not report not-executed")
	}

	cl := mkClient(t, fakeSource{"/masters": deadAddr(t), "/request-timeout": "300ms"})

	var resp EchoResp
	err := cl.Call(context.Background(), EchoReq{ID: 1}, &resp)
	if !RequestNotExecuted(err) {
		t.Fatalf("connect failure: %v, want not-executed", err)
	}

	// A marshaling failure never leaves the process.
	err = cl.Call(context.Background(), badMarshalReq{}, nil)
	if !RequestNotExecuted(err) {
		t.Fatalf("marshal failure: %v, want not-executed", err)
	}
}

type badMarshalReq struct{}

func (badMarshalReq) Cmd() uint32 { return 0x77 }

func (badMarshalReq) MarshalIProto([]byte) ([]byte, error) {
	return nil, errors.New("boom")
}

// TestClusterState pins the introspection snapshot: side-effect-free
// rows with connection state, freeze flag and breaker state.
func TestClusterState(t *testing.T) {
	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID}
	})

	addr := startServer(t, mux)
	cl := mkClient(t, fakeSource{"/masters": addr})

	// Before any call: known address, nothing connected, nothing frozen.
	rows := cl.ClusterState()
	if len(rows) != 1 {
		t.Fatalf("rows = %d, want 1", len(rows))
	}

	if r := rows[0]; r.Addr != addr || r.Shard != 1 || r.Role != Master ||
		r.State != StateNotConnected || r.Frozen || r.Breaker != breaker.Closed {
		t.Fatalf("initial row = %+v", r)
	}

	var resp EchoResp
	if err := cl.Call(context.Background(), EchoReq{ID: 7}, &resp); err != nil {
		t.Fatal(err)
	}

	if r := cl.ClusterState()[0]; r.State != StateConnected || r.Frozen {
		t.Fatalf("after call: %+v, want connected and unfrozen", r)
	}

	// A dead endpoint: the failed dial leaves NotConnected + Frozen.
	dead := mkClient(t, fakeSource{"/masters": deadAddr(t), "/request-timeout": "300ms"})
	if err := dead.Call(context.Background(), EchoReq{ID: 1}, &resp); err == nil {
		t.Fatal("call to dead endpoint must fail")
	}

	if r := dead.ClusterState()[0]; r.State != StateNotConnected || !r.Frozen {
		t.Fatalf("dead endpoint row = %+v, want not_connected and frozen", r)
	}
}

// TestE2EEagerDialPushOnly is the flow that is impossible without
// /eager-dial: a client that only attaches a mux — no calls — is
// connected shortly after NewClient, receives server pushes
// (a notification and a peer-initiated call), and keeps receiving
// after the connection is dropped and eagerly re-established.
func TestE2EEagerDialPushOnly(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()

	accepted := make(chan net.Conn, 4)
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			accepted <- nc
		}
	}()

	events := make(chan uint32, 4)
	clientMux := NewMux()
	MustHandleNotify(clientMux, func(_ context.Context, ev *Event) { events <- ev.Kind })
	MustHandle(clientMux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID + 1}
	})

	client := mkClient(t, fakeSource{"/masters": ln.Addr().String(), "/eager-dial": "true"})
	if err := client.Handle(clientMux); err != nil {
		t.Fatal(err)
	}

	// The connection appears without a single outbound message.
	acceptOne := func(what string) *conn.Conn {
		t.Helper()
		select {
		case nc := <-accepted:
			return conn.New(nc, conn.Options{Config: config.ForConn(fakeSource{}), Logger: quiet()})
		case <-time.After(5 * time.Second):
			t.Fatal("no connection: " + what)
			return nil
		}
	}
	push := func(cn *conn.Conn, kind uint32) {
		t.Helper()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		// Unprompted notification (seq 0) served by the client's mux.
		if err := cn.Notify(ctx, 0x21, binary.LittleEndian.AppendUint32(nil, kind)); err != nil {
			t.Fatal(err)
		}
		select {
		case k := <-events:
			if k != kind {
				t.Fatalf("event kind = %d, want %d", k, kind)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("push notification not received")
		}

		// Peer-initiated call: the client handler answers ID+1.
		resp, err := cn.Invoke(ctx, 0x11, binary.LittleEndian.AppendUint32(nil, 7))
		if err != nil {
			t.Fatal(err)
		}
		if got := binary.LittleEndian.Uint32(resp); got != 8 {
			t.Fatalf("reverse call response = %d, want 8", got)
		}
	}

	cn := acceptOne("eager dial after NewClient")
	push(cn, 42)

	// Drop the server side: the eager redial reconnects and pushes
	// keep working over the fresh connection.
	cn.Drop(errors.New("test: server restart"))
	push(acceptOne("eager redial after drop"), 43)
}
