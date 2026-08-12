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

// Armer tracks the deadline currently armed on the connection so that
// the staged read budgets are enforced with a bounded slack
// instead of a SetReadDeadline system call per stage: a stalled header
// or payload is detected within 1.5× its budget, an idle expiry within
// its timeout (checked at watchdog granularity), and under steady
// traffic the armed deadline is refreshed roughly once per half budget
// instead of three times per packet.
//
// The Armer belongs to the connection's reader goroutine: no locking.
type Armer struct {
	armed time.Time
}

// maxIdleWake bounds the watchdog wake interval of the first-byte
// wait: how often a quiet connection re-checks its idle budget (and,
// with the idle timeout disabled, how often a leftover stage deadline
// is pushed away).
const maxIdleWake = time.Minute

// armWait prepares the deadline for the first-byte wait against the
// fixed idle target (zero = idle disabled). The armed deadline may be
// earlier than the target — the watchdog loop in ReadPacket re-checks
// the real elapsed time and continues — but never later, and never
// more than maxIdleWake away.
func (a *Armer) armWait(nc net.Conn, now, target time.Time) error {
	if target.IsZero() {
		// Disabled idle: an unset deadline blocks indefinitely, which
		// is the contract; a leftover stage deadline stays armed and
		// the watchdog handles its firing.
		return nil
	}

	if !a.armed.IsZero() && a.armed.After(now) && !a.armed.After(target) {
		return nil
	}

	return a.set(nc, minTime(target, now.Add(maxIdleWake)))
}

// armStage guarantees a deadline within [now+budget, now+1.5×budget]
// for a bounded stage, so only a genuinely exceeded budget can fire.
// A zero budget disables the stage: any armed deadline is cleared so
// it cannot cut a legitimately slow read.
func (a *Armer) armStage(nc net.Conn, now time.Time, budget time.Duration) error {
	if budget <= 0 {
		if a.armed.IsZero() {
			return nil
		}

		return a.set(nc, time.Time{})
	}

	desired := now.Add(budget)
	if !a.armed.Before(desired) && !a.armed.After(desired.Add(budget/2)) {
		return nil
	}

	return a.set(nc, desired.Add(budget/2))
}

func (a *Armer) set(nc net.Conn, t time.Time) error {
	a.armed = t
	return nc.SetReadDeadline(t)
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}

	return b
}

// ReadPacket reads one packet from br, enforcing the three-stage read
// budgets on nc through arm: idle while waiting for the first byte,
// then header, then payload (with the Armer's bounded slack).
// The payload buffer is taken from lim.Pool; the caller owns it. A
// clean peer close while waiting for a packet returns io.EOF.
func ReadPacket(nc net.Conn, br *bufio.Reader, lim Limits, arm *Armer) (Packet, error) {
	// Fast path first: a stage whose bytes already sit in the buffered
	// reader cannot stall on the network, so its budget needs no
	// deadline and no clock read at all. Under steady traffic a whole
	// packet usually arrives in one segment and ReadPacket touches
	// neither.
	first, err := firstByte(nc, br, lim.IdleTimeout, arm)
	if err != nil {
		return Packet{}, err
	}

	// Stage 2: the remaining header bytes under the header budget.
	if br.Buffered() < HeaderSize-1 {
		if err := arm.armStage(nc, time.Now(), lim.HeaderTimeout); err != nil {
			return Packet{}, err
		}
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

	// Stage 3: payload under the payload budget.
	var payload []byte

	if h.Len > 0 {
		if br.Buffered() < int(h.Len) {
			if err := arm.armStage(nc, time.Now(), lim.PayloadTimeout); err != nil {
				return Packet{}, err
			}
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

// firstByte is stage 1: wait for a packet's first byte under the idle
// budget. Buffered input is served without touching deadline or
// clock. Otherwise the armed deadline doubles as a watchdog: a firing
// that precedes the idle target (a stale leftover from an earlier
// stage, or the maxIdleWake granularity) re-arms and keeps waiting.
func firstByte(nc net.Conn, br *bufio.Reader, idle time.Duration, arm *Armer) (byte, error) {
	if br.Buffered() > 0 {
		return br.ReadByte()
	}

	start := time.Now()

	var target time.Time
	if idle > 0 {
		target = start.Add(idle)
	}

	for now := start; ; {
		if err := arm.armWait(nc, now, target); err != nil {
			return 0, err
		}

		b, err := br.ReadByte()
		if err == nil {
			return b, nil
		}

		var ne net.Error
		if !errors.As(err, &ne) || !ne.Timeout() {
			return 0, err
		}

		now = time.Now()
		if !target.IsZero() && !now.Before(target) {
			return 0, fmt.Errorf("%w: %w", ErrIdleTimeout, err)
		}

		if target.IsZero() {
			// No idle budget: push the stale deadline away and keep
			// waiting.
			if err := arm.set(nc, now.Add(maxIdleWake)); err != nil {
				return 0, err
			}
		}
	}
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
