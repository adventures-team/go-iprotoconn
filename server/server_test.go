package server

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"
)

func TestMuxRegistration(t *testing.T) {
	m := NewMux()
	h := HandlerFunc(func(context.Context, *Incoming, ResponseWriter) {})
	if err := m.Handle(1, h); err != nil {
		t.Fatal(err)
	}
	if err := m.Handle(1, h); !errors.Is(err, ErrDuplicateType) {
		t.Fatalf("dup: %v", err)
	}
	if !m.Serves(1) || m.Serves(2) {
		t.Fatal("Serves wrong")
	}
	m.Freeze()
	if err := m.Handle(2, h); !errors.Is(err, ErrMuxFrozen) {
		t.Fatalf("frozen: %v", err)
	}
}

func TestMustHandlePanics(t *testing.T) {
	m := NewMux()
	m.MustHandle(1, HandlerFunc(func(context.Context, *Incoming, ResponseWriter) {}))
	defer func() {
		if recover() == nil {
			t.Fatal("MustHandle must panic on duplicate")
		}
	}()
	m.MustHandle(1, HandlerFunc(func(context.Context, *Incoming, ResponseWriter) {}))
}

func TestRecoverForwardsTypeSet(t *testing.T) {
	m := NewMux()
	m.MustHandle(7, HandlerFunc(func(context.Context, *Incoming, ResponseWriter) { panic("boom") }))
	wrapped := Recover(nil)(m)
	ts, ok := wrapped.(TypeSet)
	if !ok {
		t.Fatal("Recover does not forward TypeSet")
	}
	if !ts.Serves(7) || ts.Serves(8) {
		t.Fatal("forwarded Serves wrong")
	}
	// The panic must be swallowed.
	wrapped.ServeIProto(context.Background(), &Incoming{Type: 7}, &responseWriter{})
}

func TestRawRequestResponse(t *testing.T) {
	r := RawRequest(0x42, []byte("abc"))
	if r.Cmd() != 0x42 {
		t.Fatal("cmd")
	}
	out, err := r.MarshalIProto([]byte("x"))
	if err != nil || string(out) != "xabc" {
		t.Fatalf("marshal: %q %v", out, err)
	}
	var resp RawResponse
	rest, err := resp.UnmarshalIProto([]byte("payload"))
	if err != nil || len(rest) != 0 || string(resp) != "payload" {
		t.Fatalf("unmarshal: %q %q %v", resp, rest, err)
	}
}

// fakePeerOps records sends for disjointness tests.
type fakePeerOps struct {
	notified []uint32
	closed   chan struct{}
}

func (f *fakePeerOps) Notify(_ context.Context, typ uint32, _ []byte) error {
	f.notified = append(f.notified, typ)
	return nil
}
func (*fakePeerOps) Invoke(_ context.Context, _ uint32, _ []byte) ([]byte, error) {
	return []byte{1}, nil
}
func (*fakePeerOps) RemoteAddr() net.Addr      { return &net.TCPAddr{} }
func (*fakePeerOps) LocalAddr() net.Addr       { return &net.TCPAddr{} }
func (f *fakePeerOps) Closed() <-chan struct{} { return f.closed }

func TestPeerDisjointness(t *testing.T) {
	m := NewMux()
	m.MustHandle(5, HandlerFunc(func(context.Context, *Incoming, ResponseWriter) {}))
	m.Freeze()
	po := &fakePeerOps{closed: make(chan struct{})}
	p := &connPeer{po: po, types: m, strict: func() bool { return false }}

	// A locally-served type must be rejected before anything is written.
	err := p.Notify(context.Background(), RawRequest(5, nil))
	if !errors.Is(err, ErrTypeHandledLocally) {
		t.Fatalf("want ErrTypeHandledLocally, got %v", err)
	}
	if len(po.notified) != 0 {
		t.Fatal("packet was written despite the violation")
	}
	// A disjoint type goes through.
	if err := p.Notify(context.Background(), RawRequest(6, nil)); err != nil {
		t.Fatal(err)
	}

	// A handler without TypeSet serves everything: all sends blocked.
	pAll := &connPeer{po: po, types: nil}
	if err := pAll.Notify(context.Background(), RawRequest(6, nil)); !errors.Is(err, ErrTypeHandledLocally) {
		t.Fatalf("serves-all fallback: %v", err)
	}
}

func TestPeerCallStrict(t *testing.T) {
	po := &fakePeerOps{closed: make(chan struct{})}
	m := NewMux()
	m.Freeze()
	strict := false
	p := &connPeer{po: po, types: m, strict: func() bool { return strict }}

	var sink RawResponse
	// fakePeerOps returns a 1-byte payload; RawResponse consumes it all.
	if err := p.Call(context.Background(), RawRequest(9, nil), &sink); err != nil {
		t.Fatal(err)
	}
	// A sink that leaves a tail trips strict mode only.
	strict = true
	if err := p.Call(context.Background(), RawRequest(9, nil), tailResponse{}); !errors.Is(err, ErrStrictUnmarshal) {
		t.Fatalf("want ErrStrictUnmarshal, got %v", err)
	}
	strict = false
	if err := p.Call(context.Background(), RawRequest(9, nil), tailResponse{}); err != nil {
		t.Fatalf("tail must be ignored by default: %v", err)
	}
}

type tailResponse struct{}

func (tailResponse) UnmarshalIProto(b []byte) ([]byte, error) { return b, nil } // consumes nothing

func TestMuxServesConcurrentAfterFreeze(t *testing.T) {
	m := NewMux()
	m.MustHandle(1, HandlerFunc(func(context.Context, *Incoming, ResponseWriter) {}))
	m.MustHandle(2, HandlerFunc(func(context.Context, *Incoming, ResponseWriter) {}))
	m.SetLogger(slog.New(slog.NewTextHandler(io.Discard, nil)))
	m.Freeze()

	// Hammer the lock-free read path from many goroutines; under -race
	// this proves the frozen map is safely published to readers.
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)

		go func() {
			defer wg.Done()

			for range 1000 {
				if !m.Serves(1) || !m.Serves(2) || m.Serves(3) {
					t.Error("Serves returned wrong result on frozen mux")
					return
				}
				m.ServeIProto(context.Background(), &Incoming{Type: 3}, nil)
			}
		}()
	}
	wg.Wait()
}

func BenchmarkMuxServesFrozenParallel(b *testing.B) {
	m := NewMux()
	m.MustHandle(1, HandlerFunc(func(context.Context, *Incoming, ResponseWriter) {}))
	m.Freeze()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			m.Serves(1)
		}
	})
}

// TestTokenBucketLazyRefill pins the lazy-refill clock discipline: a full
// bucket serves its burst without reading the clock, denies when dry,
// and credits the elapsed time in full on the next call.
func TestTokenBucketLazyRefill(t *testing.T) {
	tb := newTokenBucket(func() int { return 100 }, func() int { return 3 })

	for i := range 3 {
		if !tb.allow() {
			t.Fatalf("burst token %d denied", i)
		}
	}

	if tb.allow() {
		t.Fatal("dry bucket must deny")
	}

	time.Sleep(50 * time.Millisecond) // 100/s × 50ms = ~5 tokens, capped at 3

	for i := range 3 {
		if !tb.allow() {
			t.Fatalf("refilled token %d denied", i)
		}
	}

	if tb.allow() {
		t.Fatal("bucket must cap at burst")
	}
}
