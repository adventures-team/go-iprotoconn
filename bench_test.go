package iprotoconn

import (
	"context"
	"fmt"
	"runtime"
	"sync/atomic"
	"testing"
)

// Steady-state allocation benchmarks: the measured numbers gate any
// future per-call pooling work. Run with:
// go test -bench=. -benchmem -run=^$ .
//
// Harness note: client and echo server share one process and its
// CPUs, so absolute numbers are relative to this harness (and to its
// clocksource — a VM without a vDSO fast path inflates every clock
// read to a syscall). The sequential benchmarks measure per-call
// overhead: one request in flight, nothing amortizes. The Parallel
// variants measure throughput, where write batching and response
// draining spread the fixed costs across concurrent calls.

func benchClient(b *testing.B) *Client {
	b.Helper()

	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID}
	})

	addr := startServerCfg(b, mux, benchServerCfg())

	return mkClient(b, benchClientCfg(fakeSource{"/masters": addr}))
}

// benchServerCfg lifts every limit that could gate a benchmark server
// instead of measuring it: the per-connection packet rate limiter
// (default 10000 packets/s — a dry bucket aborts the connection by
// design, and fast hosts exceed it), and the response write queue
// (50 packets of back-pressure, connection drop after the response
// write timeout).
func benchServerCfg() fakeSource {
	return fakeSource{"/rate-limit": "0", "/write-queue-size": "1024"}
}

// benchClientCfg is the client counterpart: the in-flight cap (1000,
// hard ErrMaxInFlight) and the write-queue back-pressure (50) are
// capacity guards, not costs to measure.
func benchClientCfg(cfg fakeSource) fakeSource {
	cfg["/request-timeout"] = "2s"
	cfg["/max-in-flight"] = "0"
	cfg["/write-queue-size"] = "1024"

	return cfg
}

// benchShardedClient starts one echo server per shard, so the client
// holds one connection per shard: parallel load spreads over
// independent reader/writer pipelines instead of funnelling through a
// single connection.
func benchShardedClient(b *testing.B, shards int) *Client {
	b.Helper()

	cfg := fakeSource{}
	for i := 1; i <= shards; i++ {
		mux := NewMux()
		MustHandle(mux, func(_ context.Context, req *ShardedReq) *EchoResp {
			return &EchoResp{ID: req.ID}
		})

		cfg[fmt.Sprintf("/shards/%d/masters", i)] = startServerCfg(b, mux, benchServerCfg())
	}

	return mkClient(b, benchClientCfg(cfg))
}

// BenchmarkClientCall measures the full stack: marshal, dispatch race,
// conn round-trip over loopback TCP, unmarshal.
func BenchmarkClientCall(b *testing.B) {
	cl := benchClient(b)
	ctx := context.Background()

	var resp EchoResp

	b.ReportAllocs()

	for b.Loop() {
		if err := cl.Call(ctx, EchoReq{ID: 7}, &resp); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClientCallParallel is the throughput view of the same
// path: GOMAXPROCS callers share the connection, so batching and
// hand-off costs amortize.
func BenchmarkClientCallParallel(b *testing.B) {
	cl := benchClient(b)
	ctx := context.Background()

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		var resp EchoResp
		for pb.Next() {
			if err := cl.Call(ctx, EchoReq{ID: 7}, &resp); err != nil {
				b.Error(err) // Fatal is not for RunParallel goroutines
				return
			}
		}
	})
}

// BenchmarkClientCallParallelSharded is the saturation view: one
// connection per shard (GOMAXPROCS shards), several workers per
// connection, so throughput is bounded by CPU rather than by one
// connection's pipeline. Each worker keeps a stable shard.
func BenchmarkClientCallParallelSharded(b *testing.B) {
	shards := runtime.GOMAXPROCS(0)
	cl := benchShardedClient(b, shards)
	ctx := context.Background()

	var workers atomic.Uint32

	b.ReportAllocs()
	b.SetParallelism(4) // several workers per connection: batching depth
	b.RunParallel(func(pb *testing.PB) {
		id := workers.Add(1) - 1 // ShardedReq routes ID k to shard k%shards+1

		var resp EchoResp
		for pb.Next() {
			if err := cl.Call(ctx, ShardedReq{ID: id}, &resp); err != nil {
				b.Error(err) // Fatal is not for RunParallel goroutines
				return
			}
		}
	})
}

// BenchmarkClientNotify measures the fire-and-forget path: marshal,
// dispatch, enqueue.
func BenchmarkClientNotify(b *testing.B) {
	cl := benchClient(b)
	ctx := context.Background()

	b.ReportAllocs()

	for b.Loop() {
		if err := cl.Notify(ctx, EchoReq{ID: 7}); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkClientNotifyParallel is the throughput view of Notify.
func BenchmarkClientNotifyParallel(b *testing.B) {
	cl := benchClient(b)
	ctx := context.Background()

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := cl.Notify(ctx, EchoReq{ID: 7}); err != nil {
				b.Error(err) // Fatal is not for RunParallel goroutines
				return
			}
		}
	})
}
