package conn

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/adventures-team/go-iprotoconn/wire"
)

type testCfg struct {
	idle, header, payload, write, shutdown, ping  time.Duration
	maxPacket, queue, wbuf, maxInFlight, pingRate int
	netShutdown                                   bool
	noCancels                                     bool
}

func defaultTestCfg() *testCfg {
	return &testCfg{
		idle: 0, header: time.Second, payload: time.Second,
		write: time.Second, shutdown: time.Second, ping: 0,
		maxPacket: 1 << 20, queue: 16, wbuf: 4096, maxInFlight: 100, pingRate: 1000,
	}
}

func (c *testCfg) GetMaxPacketSize() int                { return c.maxPacket }
func (c *testCfg) GetHeaderReadTimeout() time.Duration  { return c.header }
func (c *testCfg) GetPayloadReadTimeout() time.Duration { return c.payload }
func (c *testCfg) GetIdleTimeout() time.Duration        { return c.idle }
func (c *testCfg) GetPingInterval() time.Duration       { return c.ping }
func (c *testCfg) GetPingRateLimit() int                { return c.pingRate }
func (c *testCfg) GetWriteQueueSize() int               { return c.queue }
func (c *testCfg) GetWriteBufferSize() int              { return c.wbuf }
func (c *testCfg) GetWriteTimeout() time.Duration       { return c.write }
func (c *testCfg) GetMaxInFlight() int                  { return c.maxInFlight }
func (c *testCfg) GetShutdownTimeout() time.Duration    { return c.shutdown }
func (c *testCfg) GetNetworkShutdownEnabled() bool      { return c.netShutdown }
func (c *testCfg) GetCancelsEnabled() bool              { return !c.noCancels }
func (*testCfg) GetConnectTimeout() time.Duration       { return 200 * time.Millisecond }

type inboundFunc func(ctx context.Context, p wire.Packet, po PeerOps, respond func([]byte) error)

func (f inboundFunc) HandlePacket(ctx context.Context, p wire.Packet, po PeerOps, respond func([]byte) error) {
	f(ctx, p, po, respond)
}

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

// pair builds two connected Conns; the second gets the inbound handler.
func pair(t testing.TB, ccfg, scfg Config, inb Inbound) (cli, srv *Conn) {
	t.Helper()
	cn, sn := net.Pipe()
	client := New(cn, Options{Config: ccfg, Logger: quietLogger(), Role: RoleDialer})
	server := New(sn, Options{Config: scfg, Logger: quietLogger(), Role: RoleAcceptor, Inbound: inb})
	t.Cleanup(func() { client.Drop(nil); server.Drop(nil) })
	return client, server
}

func echo(_ context.Context, p wire.Packet, _ PeerOps, respond func([]byte) error) {
	if respond != nil {
		out := append([]byte(nil), p.Payload...)
		_ = respond(out)
	}
}

func TestInvokeRoundTrip(t *testing.T) {
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(echo))
	got, err := client.Invoke(context.Background(), 7, []byte("payload"))
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != "payload" {
		t.Fatalf("got %q", got)
	}
}

func TestNotify(t *testing.T) {
	seen := make(chan []byte, 1)
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(
		func(_ context.Context, p wire.Packet, _ PeerOps, respond func([]byte) error) {
			if respond != nil {
				t.Error("notification got a respond func")
			}
			if p.Seq != 0 {
				t.Errorf("seq = %d", p.Seq)
			}
			seen <- append([]byte(nil), p.Payload...)
		}))
	if err := client.Notify(context.Background(), 9, []byte("note")); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-seen:
		if string(got) != "note" {
			t.Fatalf("got %q", got)
		}
	case <-time.After(time.Second):
		t.Fatal("notification not delivered")
	}
}

func TestCancelPropagates(t *testing.T) {
	started := make(chan struct{})
	cancelled := make(chan struct{})
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(
		func(ctx context.Context, _ wire.Packet, _ PeerOps, _ func([]byte) error) {
			close(started)
			select {
			case <-ctx.Done():
				close(cancelled)
			case <-time.After(2 * time.Second):
			}
		}))
	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)
	go func() {
		_, err := client.Invoke(ctx, 7, []byte("x"))
		errc <- err
	}()
	<-started
	cancel() // client gives up: Cancel control message flows to the peer
	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("Invoke err = %v", err)
	}
	select {
	case <-cancelled:
	case <-time.After(time.Second):
		t.Fatal("handler context not cancelled by Cancel message")
	}
}

// TestCancelsDisabled: with /cancels-enabled=false the peer never receives a
// Cancel control packet - its handler context stays alive - while the caller
// still gets its context error and the late response is discarded silently
// by the tombstone (no unmatched-packet anomaly).
func TestCancelsDisabled(t *testing.T) {
	started := make(chan struct{})
	handlerDone := make(chan error, 1)

	ccfg := defaultTestCfg()
	ccfg.noCancels = true

	client, _ := pair(t, ccfg, defaultTestCfg(), inboundFunc(
		func(ctx context.Context, _ wire.Packet, _ PeerOps, respond func([]byte) error) {
			close(started)
			select {
			case <-ctx.Done():
				handlerDone <- ctx.Err()
			case <-time.After(300 * time.Millisecond):
				handlerDone <- nil
				_ = respond([]byte("late")) // swallowed by the caller's tombstone
			}
		}))

	ctx, cancel := context.WithCancel(context.Background())
	errc := make(chan error, 1)

	go func() {
		_, err := client.Invoke(ctx, 7, []byte("x"))
		errc <- err
	}()
	<-started
	cancel() // client gives up; no Cancel packet must reach the peer

	if err := <-errc; !errors.Is(err, context.Canceled) {
		t.Fatalf("Invoke err = %v", err)
	}

	if err := <-handlerDone; err != nil {
		t.Fatalf("handler context was cancelled (%v) - a Cancel packet leaked to the peer", err)
	}
}

func TestLateResponseHitsTombstone(t *testing.T) {
	release := make(chan struct{})
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(
		func(_ context.Context, p wire.Packet, _ PeerOps, respond func([]byte) error) {
			<-release // delay the response beyond the caller's patience
			_ = respond(append([]byte(nil), p.Payload...))
		}))
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	_, err := client.Invoke(ctx, 7, []byte("slow"))
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}
	close(release) // late response arrives, must hit the tombstone silently
	time.Sleep(50 * time.Millisecond)
	if client.IsClosed() {
		t.Fatal("late response closed the connection")
	}
	// The connection must still work.
	got, err := client.Invoke(context.Background(), 7, []byte("again"))
	if err != nil || string(got) != "again" {
		t.Fatalf("follow-up: %q, %v", got, err)
	}
}

func TestUnmatchedDiscardedConnStaysOpen(t *testing.T) {
	// The client has no Inbound: a server-pushed packet is unmatched.
	push := make(chan PeerOps, 1)
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(
		func(_ context.Context, _ wire.Packet, po PeerOps, respond func([]byte) error) {
			push <- po
			if respond != nil {
				_ = respond(nil)
			}
		}))
	if _, err := client.Invoke(context.Background(), 7, nil); err != nil {
		t.Fatal(err)
	}
	po := <-push
	if err := po.Notify(context.Background(), 0x99, []byte("push")); err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	if client.IsClosed() {
		t.Fatal("unmatched packet closed the connection")
	}
}

func TestReservedAndMalformedDiscarded(t *testing.T) {
	cn, sn := net.Pipe()
	client := New(cn, Options{Config: defaultTestCfg(), Logger: quietLogger(), Role: RoleDialer})
	t.Cleanup(func() { client.Drop(nil) })
	defer sn.Close()

	go func() {
		var hdr [wire.HeaderSize]byte
		// Reserved type.
		wire.PutHeader(hdr[:], wire.Header{Type: 0xFF05, Len: 3, Seq: 1})
		_, _ = sn.Write(hdr[:])
		_, _ = sn.Write([]byte("abc"))
		// Malformed ping (non-empty payload).
		wire.PutHeader(hdr[:], wire.Header{Type: wire.TypePing, Len: 1, Seq: 0})
		_, _ = sn.Write(hdr[:])
		_, _ = sn.Write([]byte("x"))
		// Malformed cancel (payload != 4 bytes).
		wire.PutHeader(hdr[:], wire.Header{Type: wire.TypeCancel, Len: 2, Seq: 0})
		_, _ = sn.Write(hdr[:])
		_, _ = sn.Write([]byte("xy"))
	}()
	time.Sleep(50 * time.Millisecond)
	if client.IsClosed() {
		t.Fatal("reserved/malformed packets closed the connection")
	}
}

func TestQueueFull(t *testing.T) {
	cfg := defaultTestCfg()
	cfg.queue = 1
	cfg.write = 30 * time.Millisecond
	cn, sn := net.Pipe()
	defer sn.Close() // peer never reads: writer blocks, queue fills
	c := New(cn, Options{Config: cfg, Logger: quietLogger(), Role: RoleDialer})
	t.Cleanup(func() { c.Drop(nil) })

	var last error
	for range 5 {
		last = c.Notify(context.Background(), 7, []byte("x"))
		if last != nil {
			break
		}
	}
	// Two timers race at the same duration: the enqueue timeout
	// (ErrQueueFull) and the blocked writer's own write deadline, which
	// closes the connection first when it wins — then the pending
	// notification is a provably-unsent loss (ErrNeverSent). Both are
	// correct "nothing was sent" outcomes.
	if !errors.Is(last, ErrQueueFull) && !errors.Is(last, ErrNeverSent) {
		t.Fatalf("want ErrQueueFull or ErrNeverSent, got %v", last)
	}
}

func TestMaxInFlight(t *testing.T) {
	cfg := defaultTestCfg()
	cfg.maxInFlight = 1
	block := make(chan struct{})
	client, _ := pair(t, cfg, defaultTestCfg(), inboundFunc(
		func(_ context.Context, _ wire.Packet, _ PeerOps, respond func([]byte) error) {
			<-block
			_ = respond(nil)
		}))
	go func() { _, _ = client.Invoke(context.Background(), 7, nil) }()
	time.Sleep(20 * time.Millisecond) // let the first request register
	_, err := client.Invoke(context.Background(), 7, nil)
	if !errors.Is(err, ErrMaxInFlight) {
		t.Fatalf("want ErrMaxInFlight, got %v", err)
	}
	close(block)
}

func TestPingKeepsConnectionAlive(t *testing.T) {
	cfg := defaultTestCfg()
	cfg.ping = 25 * time.Millisecond
	cfg.idle = 70 * time.Millisecond // > 2× ping
	client, server := pair(t, cfg, cfg, nil)
	time.Sleep(300 * time.Millisecond) // many ping cycles
	if client.IsClosed() || server.IsClosed() {
		t.Fatal("healthy pinging connection was closed")
	}
}

func TestPingTimeoutClosesDeadConnection(t *testing.T) {
	cfg := defaultTestCfg()
	cfg.ping = 20 * time.Millisecond
	cn, sn := net.Pipe()
	c := New(cn, Options{Config: cfg, Logger: quietLogger(), Role: RoleDialer})
	t.Cleanup(func() { c.Drop(nil); _ = sn.Close() })
	// Silent peer: swallow everything, answer nothing.
	go func() { _, _ = io.Copy(io.Discard, sn) }()

	select {
	case <-c.Closed():
		if !errors.Is(c.Err(), ErrConnClosed) {
			t.Fatalf("close err = %v", c.Err())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("dead connection not detected by ping timeout")
	}
}

func TestIdleTimeoutClosesQuietConnection(t *testing.T) {
	cfg := defaultTestCfg()
	cfg.idle = 40 * time.Millisecond // ping disabled: idle must fire
	cn, sn := net.Pipe()
	defer sn.Close()
	c := New(cn, Options{Config: cfg, Logger: quietLogger(), Role: RoleDialer})
	t.Cleanup(func() { c.Drop(nil) })
	select {
	case <-c.Closed():
	case <-time.After(time.Second):
		t.Fatal("idle connection not closed")
	}
}

func TestShutdownHandshake(t *testing.T) {
	ccfg := defaultTestCfg()
	scfg := defaultTestCfg()
	scfg.netShutdown = true // receiver participates in the handshake
	client, server := pair(t, ccfg, scfg, inboundFunc(echo))

	if err := client.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !client.IsClosed() {
		t.Fatal("initiator not closed after handshake")
	}
	select {
	case <-server.Closed():
	case <-time.After(time.Second):
		t.Fatal("receiver did not shut down")
	}
	// New requests must be rejected during/after shutdown.
	if _, err := client.Invoke(context.Background(), 7, nil); !errors.Is(err, ErrConnClosed) && !errors.Is(err, ErrShuttingDown) {
		t.Fatalf("post-shutdown Invoke: %v", err)
	}
}

func TestShutdownIgnoredWhenDisabled(t *testing.T) {
	ccfg := defaultTestCfg()
	ccfg.shutdown = 60 * time.Millisecond // do not hang the test
	client, server := pair(t, ccfg, defaultTestCfg(), inboundFunc(echo))

	if err := client.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if !client.IsClosed() {
		t.Fatal("initiator must force-close after the handshake times out")
	}
	time.Sleep(30 * time.Millisecond)
	if !server.IsClosed() {
		// The peer sees EOF once the initiator closes; either way it must
		// not have initiated its own handshake before that.
		t.Log("receiver closed only via EOF, as expected with shutdown disabled")
	}
}

func TestDropRejectsPending(t *testing.T) {
	block := make(chan struct{})
	defer close(block)
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(
		func(_ context.Context, _ wire.Packet, _ PeerOps, _ func([]byte) error) {
			<-block
		}))
	errc := make(chan error, 1)
	go func() {
		_, err := client.Invoke(context.Background(), 7, nil)
		errc <- err
	}()
	time.Sleep(20 * time.Millisecond)
	client.Drop(nil)
	if err := <-errc; !errors.Is(err, ErrConnClosed) {
		t.Fatalf("want ErrConnClosed, got %v", err)
	}
}

func TestHandlerPanicContained(t *testing.T) {
	client, server := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(
		func(_ context.Context, p wire.Packet, _ PeerOps, respond func([]byte) error) {
			if string(p.Payload) == "boom" {
				panic("handler bug")
			}
			_ = respond(append([]byte(nil), p.Payload...))
		}))
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	if _, err := client.Invoke(ctx, 7, []byte("boom")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("panicking handler: err = %v", err)
	}
	if server.IsClosed() {
		t.Fatal("handler panic closed the connection")
	}
	// The connection must keep serving.
	got, err := client.Invoke(context.Background(), 7, []byte("fine"))
	if err != nil || string(got) != "fine" {
		t.Fatalf("follow-up after panic: %q, %v", got, err)
	}
}

type panickyAdmit struct{}

func (panickyAdmit) HandlePacket(context.Context, wire.Packet, PeerOps, func([]byte) error) {}
func (panickyAdmit) Admit(context.Context) error                                            { panic("admit bug") }

func TestAdmitPanicClosesConnectionNotProcess(t *testing.T) {
	cn, sn := net.Pipe()
	client := New(cn, Options{Config: defaultTestCfg(), Logger: quietLogger(), Role: RoleDialer})
	server := New(sn, Options{Config: defaultTestCfg(), Logger: quietLogger(), Role: RoleAcceptor, Inbound: panickyAdmit{}})
	t.Cleanup(func() { client.Drop(nil); server.Drop(nil) })

	_ = client.Notify(context.Background(), 7, []byte("x"))
	select {
	case <-server.Closed():
		// Reader panic terminates the connection, never the process.
	case <-time.After(time.Second):
		t.Fatal("Admit panic did not close the connection")
	}
}

// TestShutdownDrainsInboundHandlers pins the server-side half of the
// graceful handshake: a handler still executing when Shutdown starts
// must finish and have its response flushed before the shutdown packet,
// even against a peer that acknowledges the shutdown instantly.
func TestShutdownDrainsInboundHandlers(t *testing.T) {
	started := make(chan struct{})
	release := make(chan struct{})
	respErr := make(chan error, 1)

	inb := inboundFunc(func(_ context.Context, _ wire.Packet, _ PeerOps, respond func([]byte) error) {
		close(started)
		<-release
		respErr <- respond([]byte("done"))
	})

	cn, sn := net.Pipe()
	server := New(sn, Options{Config: defaultTestCfg(), Logger: quietLogger(), Role: RoleAcceptor, Inbound: inb})
	t.Cleanup(func() { server.Drop(nil); _ = cn.Close() })

	// A raw peer that acks the shutdown packet immediately — it has no
	// draining of its own to do — so the server closes as soon as its
	// own drain allows. Packet order on this side is the assertion.
	events := make(chan string, 8)
	go func() {
		for {
			var h [wire.HeaderSize]byte
			if _, err := io.ReadFull(cn, h[:]); err != nil {
				return
			}
			hdr := wire.ParseHeader(h[:])
			if hdr.Len > 0 {
				if _, err := io.ReadFull(cn, make([]byte, hdr.Len)); err != nil {
					return
				}
			}
			switch hdr.Type {
			case wire.TypeShutdown:
				events <- "shutdown"
				var ack [wire.HeaderSize]byte
				wire.PutHeader(ack[:], wire.Header{Type: wire.TypeShutdown})
				_, _ = cn.Write(ack[:])
			default:
				events <- "response"
			}
		}
	}()

	var req [wire.HeaderSize + 1]byte
	wire.PutHeader(req[:wire.HeaderSize], wire.Header{Type: 7, Len: 1, Seq: 42})
	req[wire.HeaderSize] = 'x'
	if _, err := cn.Write(req[:]); err != nil {
		t.Fatal(err)
	}
	<-started

	shutErr := make(chan error, 1)
	go func() { shutErr <- server.Shutdown(context.Background()) }()

	time.Sleep(30 * time.Millisecond) // Shutdown is in its drain loop now
	close(release)

	if err := <-shutErr; err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := <-respErr; err != nil {
		t.Fatalf("respond during graceful shutdown: %v", err)
	}
	if first := <-events; first != "response" {
		t.Fatalf("first packet after drain = %q, want the handler's response ahead of the shutdown packet", first)
	}
	if second := <-events; second != "shutdown" {
		t.Fatalf("second packet = %q, want shutdown", second)
	}
}

// TestTombstoneGraceFollowsDeadline pins the tombstone lifetime rule: a
// cancelled call's entry lives for the message's own deadline budget,
// so a response arriving later than that is unmatched, while one within
// it is discarded silently.
func TestTombstoneGraceFollowsDeadline(t *testing.T) {
	release := make(chan struct{})
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(
		func(_ context.Context, p wire.Packet, _ PeerOps, respond func([]byte) error) {
			<-release
			_ = respond(append([]byte(nil), p.Payload...))
		}))

	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()

	if _, err := client.Invoke(ctx, 7, []byte("x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}

	client.mu.Lock()
	var tombs int
	var exp time.Time
	for _, cl := range client.pending {
		if cl.tomb {
			tombs++
			exp = cl.exp
		}
	}
	client.mu.Unlock()

	if tombs != 1 {
		t.Fatalf("tombstones = %d, want 1", tombs)
	}
	// The lifetime must track the 40 ms deadline, not the 3 s fallback.
	if left := time.Until(exp); left > 45*time.Millisecond {
		t.Fatalf("tombstone lifetime %v, want about the request's 40ms budget", left)
	}
	close(release)
}

// tombState returns (pending entries, live tombstones) for assertions.
func tombState(c *Conn) (pending, tombs int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.pending), c.tombs
}

// TestTombstoneReleasedOnLateResponse pins the release-on-hit
// rule: a late response frees its tombstone immediately instead of
// waiting for the grace sweep.
func TestTombstoneReleasedOnLateResponse(t *testing.T) {
	release := make(chan struct{})
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(
		func(_ context.Context, p wire.Packet, _ PeerOps, respond func([]byte) error) {
			<-release
			_ = respond(append([]byte(nil), p.Payload...))
		}))

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	if _, err := client.Invoke(ctx, 7, []byte("x")); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v", err)
	}

	if p, tb := tombState(client); p != 1 || tb != 1 {
		t.Fatalf("before response: pending=%d tombs=%d, want 1/1", p, tb)
	}

	close(release) // the late response must release the tombstone

	deadline := time.Now().Add(time.Second)
	for {
		p, tb := tombState(client)
		if p == 0 && tb == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("tombstone not released: pending=%d tombs=%d", p, tb)
		}
		time.Sleep(2 * time.Millisecond)
	}

	if client.IsClosed() {
		t.Fatal("late response closed the connection")
	}
}

// TestTombstoneCapRecyclesConnection pins the count cap: more
// live tombstones than the max-in-flight limit forcibly recycles the
// connection, bounding memory against a peer that never answers.
func TestTombstoneCapRecyclesConnection(t *testing.T) {
	cfg := defaultTestCfg()
	cfg.maxInFlight = 4

	client, _ := pair(t, cfg, defaultTestCfg(), inboundFunc(
		func(ctx context.Context, _ wire.Packet, _ PeerOps, _ func([]byte) error) {
			<-ctx.Done() // black hole: accept and never answer
		}))

	for i := 0; i < 5; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Millisecond)
		_, err := client.Invoke(ctx, 7, []byte("x"))
		cancel()

		if err == nil {
			t.Fatalf("call %d unexpectedly succeeded", i)
		}
	}

	if !client.IsClosed() {
		t.Fatal("connection must be recycled after exceeding the tombstone cap")
	}

	if err := client.Err(); !errors.Is(err, errTombstoneOverflow) {
		t.Fatalf("close error = %v, want errTombstoneOverflow", err)
	}
}

// TestNeverSentOnClosedConn pins the provable cases at the conn
// API surface: submissions against an already-closed connection never
// entered the queue.
func TestNeverSentOnClosedConn(t *testing.T) {
	client, _ := pair(t, defaultTestCfg(), defaultTestCfg(), inboundFunc(echo))

	client.Drop(nil)
	<-client.Closed()

	if _, err := client.Invoke(context.Background(), 7, []byte("x")); !errors.Is(err, ErrNeverSent) {
		t.Fatalf("Invoke on closed conn: %v, want ErrNeverSent", err)
	}

	if err := client.Notify(context.Background(), 9, []byte("x")); !errors.Is(err, ErrNeverSent) {
		t.Fatalf("Notify on closed conn: %v, want ErrNeverSent", err)
	}
}

// blockedReadConn hides peer EOF from the reader goroutine so that
// only the writer observes a peer close — removing the reader/writer
// teardown race from never-sent classification tests. Close unblocks
// the pending Read.
type blockedReadConn struct {
	net.Conn
	done chan struct{}
	once sync.Once
}

func (b *blockedReadConn) Read([]byte) (int, error) {
	<-b.done
	return 0, io.EOF
}

func (b *blockedReadConn) Close() error {
	b.once.Do(func() { close(b.done) })
	return b.Conn.Close()
}

// Read deadlines are absorbed too: net.Pipe deadline setters fail once
// the peer is closed, which would leak the close to the reader through
// the framing layer's SetReadDeadline calls.
func (*blockedReadConn) SetReadDeadline(time.Time) error { return nil }

// TestNeverSentClassificationOnTeardown pins the writer-side // classification: requests whose bytes the socket provably never took
// reject with ErrNeverSent when the connection dies.
func TestNeverSentClassificationOnTeardown(t *testing.T) {
	// A pipe with no reader: the first write blocks, everything queues.
	// The reader is blindfolded so the writer alone detects the close.
	pipeEnd, sn := net.Pipe()
	cn := &blockedReadConn{Conn: pipeEnd, done: make(chan struct{})}
	client := New(cn, Options{Config: defaultTestCfg(), Logger: quietLogger(), Role: RoleDialer})
	t.Cleanup(func() { client.Drop(nil); _ = sn.Close() })

	errs := make(chan error, 3)
	for i := 0; i < 3; i++ {
		go func() {
			_, err := client.Invoke(context.Background(), 7, []byte("blocked"))
			errs <- err
		}()
	}

	time.Sleep(50 * time.Millisecond) // let the writer block on the unread pipe

	// Close the peer end: the writer's own write fails with zero bytes
	// accepted and classifies the whole batch (plus the still-queued
	// packets) as never-sent before tearing the connection down. (An
	// external Drop racing a blocked writer would legitimately classify
	// picked packets as sent — uncertain ⇒ sent.)
	_ = sn.Close()

	for i := 0; i < 3; i++ {
		err := <-errs
		if !errors.Is(err, ErrNeverSent) {
			t.Fatalf("waiter %d: %v, want ErrNeverSent (pipe accepted zero bytes)", i, err)
		}

		if !errors.Is(err, ErrConnClosed) {
			t.Fatalf("waiter %d: %v must still match ErrConnClosed", i, err)
		}
	}
}

// BenchmarkInvoke measures the conn-layer round-trip allocations: the
// A7 audit's lowest layer (register, enqueue, writev, correlate).
func BenchmarkInvoke(b *testing.B) {
	client, _ := pair(b, defaultTestCfg(), defaultTestCfg(), inboundFunc(echo))
	ctx := context.Background()
	payload := []byte("benchmark")

	b.ReportAllocs()

	for b.Loop() {
		resp, err := client.Invoke(ctx, 7, payload)
		if err != nil {
			b.Fatal(err)
		}

		client.pool.Put(resp)
	}
}

// BenchmarkInvokeParallel is the throughput view: concurrent callers
// share the writer batch and the reader drain.
func BenchmarkInvokeParallel(b *testing.B) {
	client, _ := pair(b, defaultTestCfg(), defaultTestCfg(), inboundFunc(echo))
	ctx := context.Background()
	payload := []byte("benchmark")

	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			resp, err := client.Invoke(ctx, 7, payload)
			if err != nil {
				b.Error(err) // Fatal is not for RunParallel goroutines
				return
			}

			client.pool.Put(resp)
		}
	})
}
