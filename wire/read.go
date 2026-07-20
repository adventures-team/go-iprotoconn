package wire

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// Read-stage failures, distinguishable for close-reason accounting;
// matched with errors.Is.
var (
	ErrIdleTimeout    = errors.New("iproto: idle timeout")
	ErrHeaderTimeout  = errors.New("iproto: header read timeout")
	ErrPayloadTimeout = errors.New("iproto: payload read timeout")
	ErrOversized      = errors.New("iproto: payload exceeds size limit")
)

// Limits carries the per-packet read parameters, supplied live from
// configuration on every ReadPacket call.
type Limits struct {
	IdleTimeout    time.Duration // 0 = no idle deadline
	HeaderTimeout  time.Duration // after the first header byte
	PayloadTimeout time.Duration
	MaxPacketSize  int
	Pool           Pool
}

// ReadPacket reads one packet from br, applying the three-stage read
// deadlines on nc: idle while waiting for the first byte, then header,
// then payload. The payload buffer is taken from
// lim.Pool; the caller owns it. A clean peer close while waiting for a
// packet returns io.EOF.
func ReadPacket(nc net.Conn, br *bufio.Reader, lim Limits) (Packet, error) {
	// Stage 1: wait for the first byte under the idle deadline.
	if err := setDeadline(nc, lim.IdleTimeout); err != nil {
		return Packet{}, err
	}

	first, err := br.ReadByte()
	if err != nil {
		return Packet{}, stageErr(err, ErrIdleTimeout)
	}

	// Stage 2: the remaining header bytes under the header deadline.
	if err := setDeadline(nc, lim.HeaderTimeout); err != nil {
		return Packet{}, err
	}

	var hdr [HeaderSize]byte

	hdr[0] = first
	if _, err := io.ReadFull(br, hdr[1:]); err != nil {
		return Packet{}, stageErr(err, ErrHeaderTimeout)
	}

	h := ParseHeader(hdr[:])

	// Size check before allocating the payload buffer.
	if lim.MaxPacketSize > 0 && int64(h.Len) > int64(lim.MaxPacketSize) {
		return Packet{Header: h}, fmt.Errorf("%w: %d > %d", ErrOversized, h.Len, lim.MaxPacketSize)
	}

	// Stage 3: payload under the payload deadline.
	var payload []byte

	if h.Len > 0 {
		if err := setDeadline(nc, lim.PayloadTimeout); err != nil {
			return Packet{}, err
		}

		pool := lim.Pool
		if pool == nil {
			pool = NopPool
		}

		payload = pool.Get(int(h.Len))
		if _, err := io.ReadFull(br, payload); err != nil {
			pool.Put(payload)
			return Packet{Header: h}, stageErr(err, ErrPayloadTimeout)
		}
	}

	return Packet{Header: h, Payload: payload}, nil
}

func setDeadline(nc net.Conn, d time.Duration) error {
	if d <= 0 {
		return nc.SetReadDeadline(time.Time{})
	}

	return nc.SetReadDeadline(time.Now().Add(d))
}

// stageErr maps a deadline expiry to its stage sentinel; other errors
// (EOF, connection reset) pass through unchanged.
func stageErr(err error, stage error) error {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("%w: %w", stage, err)
	}
	// A partial header/payload cut off by EOF is an unexpected close.
	if errors.Is(err, io.ErrUnexpectedEOF) && stage != ErrIdleTimeout {
		return err
	}

	return err
}
