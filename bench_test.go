package iprotoconn

import (
	"context"
	"testing"
)

// Steady-state allocation benchmarks: the measured numbers gate any
// future per-call pooling work. Run with:
// go test -bench=. -benchmem -run=^$ .

func benchClient(b *testing.B) *Client {
	b.Helper()

	mux := NewMux()
	MustHandle(mux, func(_ context.Context, req *EchoReq) *EchoResp {
		return &EchoResp{ID: req.ID}
	})

	return mkClient(b, fakeSource{"/masters": startServer(b, mux), "/request-timeout": "2s"})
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
