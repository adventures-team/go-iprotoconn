package wire

import (
	"bufio"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

func TestHeaderRoundTrip(t *testing.T) {
	h := Header{Type: 0x1234, Len: 0xDEAD, Seq: 0xBEEF}
	var b [HeaderSize]byte
	PutHeader(b[:], h)
	// Little-endian spot check.
	if b[0] != 0x34 || b[1] != 0x12 {
		t.Fatalf("not little-endian: % x", b)
	}
	if got := ParseHeader(b[:]); got != h {
		t.Fatalf("round trip: got %+v want %+v", got, h)
	}
}

func TestNextSeqSkipsZero(t *testing.T) {
	seq.Store(0xFFFFFFFE)
	if got := NextSeq(); got != 0xFFFFFFFF {
		t.Fatalf("got %d", got)
	}
	if got := NextSeq(); got != 1 {
		t.Fatalf("wrap: got %d, want 1", got)
	}
}

func TestPoolClasses(t *testing.T) {
	p := NewPool()
	for _, n := range []int{1, 63, 64, 65, 4096, 1 << 20, 1<<20 + 1} {
		b := p.Get(n)
		if len(b) != n {
			t.Fatalf("len(Get(%d)) = %d", n, len(b))
		}
		p.Put(b)
	}
}

func TestControlPredicates(t *testing.T) {
	if !IsControl(TypePing) || !IsControl(TypeShutdown) || !IsControl(TypeCancel) {
		t.Fatal("control types not recognized")
	}
	if IsReserved(TypePing) || !IsReserved(0xFF03) || !IsReserved(0xFFFFFFFF) || IsReserved(0xFEFF) {
		t.Fatal("reserved range wrong")
	}
}

func writePacket(w io.Writer, p Packet) {
	var hdr [HeaderSize]byte
	p.Len = uint32(len(p.Payload))
	PutHeader(hdr[:], p.Header)
	_, _ = w.Write(hdr[:])
	_, _ = w.Write(p.Payload)
}

func TestReadPacket(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	go writePacket(client, Packet{Header: Header{Type: 7, Seq: 42}, Payload: []byte("hello")})

	lim := Limits{IdleTimeout: time.Second, HeaderTimeout: time.Second, PayloadTimeout: time.Second, MaxPacketSize: 1 << 20, Pool: NopPool}
	got, err := ReadPacket(server, bufio.NewReader(server), lim, &Armer{})
	if err != nil {
		t.Fatal(err)
	}
	if got.Type != 7 || got.Seq != 42 || string(got.Payload) != "hello" {
		t.Fatalf("got %+v %q", got.Header, got.Payload)
	}
}

func TestReadPacketOversized(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	go func() {
		var hdr [HeaderSize]byte
		PutHeader(hdr[:], Header{Type: 1, Len: 2 << 20, Seq: 1})
		_, _ = client.Write(hdr[:])
	}()

	lim := Limits{IdleTimeout: time.Second, HeaderTimeout: time.Second, PayloadTimeout: time.Second, MaxPacketSize: 1 << 20, Pool: NopPool}
	_, err := ReadPacket(server, bufio.NewReader(server), lim, &Armer{})
	if !errors.Is(err, ErrOversized) {
		t.Fatalf("want ErrOversized, got %v", err)
	}
}

func TestReadPacketStageTimeouts(t *testing.T) {
	t.Run("idle", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		lim := Limits{IdleTimeout: 20 * time.Millisecond, HeaderTimeout: time.Second, PayloadTimeout: time.Second, Pool: NopPool}
		_, err := ReadPacket(server, bufio.NewReader(server), lim, &Armer{})
		if !errors.Is(err, ErrIdleTimeout) {
			t.Fatalf("want ErrIdleTimeout, got %v", err)
		}
	})
	t.Run("header", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		go func() { _, _ = client.Write([]byte{0x01}) }() // one header byte, then silence
		lim := Limits{IdleTimeout: time.Second, HeaderTimeout: 20 * time.Millisecond, PayloadTimeout: time.Second, Pool: NopPool}
		_, err := ReadPacket(server, bufio.NewReader(server), lim, &Armer{})
		if !errors.Is(err, ErrHeaderTimeout) {
			t.Fatalf("want ErrHeaderTimeout, got %v", err)
		}
	})
	t.Run("payload", func(t *testing.T) {
		client, server := net.Pipe()
		defer client.Close()
		defer server.Close()
		go func() {
			var hdr [HeaderSize]byte
			PutHeader(hdr[:], Header{Type: 1, Len: 100, Seq: 1})
			_, _ = client.Write(hdr[:]) // header only, payload never arrives
		}()
		lim := Limits{IdleTimeout: time.Second, HeaderTimeout: time.Second, PayloadTimeout: 20 * time.Millisecond, MaxPacketSize: 1 << 20, Pool: NopPool}
		_, err := ReadPacket(server, bufio.NewReader(server), lim, &Armer{})
		if !errors.Is(err, ErrPayloadTimeout) {
			t.Fatalf("want ErrPayloadTimeout, got %v", err)
		}
	})
	t.Run("eof", func(t *testing.T) {
		client, server := net.Pipe()
		defer server.Close()
		go func() { // close while the reader is blocked waiting for a packet
			time.Sleep(10 * time.Millisecond)
			client.Close()
		}()
		lim := Limits{IdleTimeout: time.Second, Pool: NopPool}
		_, err := ReadPacket(server, bufio.NewReader(server), lim, &Armer{})
		if !errors.Is(err, io.EOF) {
			t.Fatalf("want EOF, got %v", err)
		}
	})
}

// TestReadPacketSurvivesStaleDeadline pins the watchdog behaviour of
// the first-byte wait: a leftover armed deadline firing while the
// connection is legitimately quiet (idle timeout disabled) must not
// fail the read — the deadline is pushed away and the packet is still
// delivered.
func TestReadPacketSurvivesStaleDeadline(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	arm := &Armer{}
	// Simulate a stale stage deadline: armed to fire almost instantly.
	if err := arm.set(server, time.Now().Add(20*time.Millisecond)); err != nil {
		t.Fatal(err)
	}

	go func() {
		time.Sleep(120 * time.Millisecond) // well past the stale deadline

		var hdr [HeaderSize]byte
		PutHeader(hdr[:], Header{Type: 7, Len: 2, Seq: 1})
		_, _ = client.Write(append(hdr[:], 'h', 'i'))
	}()

	lim := Limits{HeaderTimeout: time.Second, PayloadTimeout: time.Second, MaxPacketSize: 1 << 20}

	pkt, err := ReadPacket(server, bufio.NewReader(server), lim, arm)
	if err != nil {
		t.Fatalf("stale deadline must not fail the wait: %v", err)
	}

	if string(pkt.Payload) != "hi" {
		t.Fatalf("payload = %q", pkt.Payload)
	}
}

// TestReadPacketIdleStillFires pins that the watchdog does not weaken
// idle enforcement: with an idle budget set, a quiet connection fails
// with ErrIdleTimeout close to the budget.
func TestReadPacketIdleStillFires(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	lim := Limits{IdleTimeout: 60 * time.Millisecond, HeaderTimeout: time.Second, PayloadTimeout: time.Second}

	start := time.Now()

	_, err := ReadPacket(server, bufio.NewReader(server), lim, &Armer{})
	if !errors.Is(err, ErrIdleTimeout) {
		t.Fatalf("err = %v, want ErrIdleTimeout", err)
	}

	if e := time.Since(start); e < 55*time.Millisecond || e > 500*time.Millisecond {
		t.Fatalf("fired after %v, want near the 60ms budget", e)
	}
}
