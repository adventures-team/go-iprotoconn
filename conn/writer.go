package conn

import (
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/adventures-team/go-iprotoconn/internal/safe"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// enqueue queues a packet for the writer, waiting at most timeout when
// the queue is full. The payload must not be
// modified by the caller after enqueue succeeds; it is not returned to
// the pool by the connection (retries and hedged copies may reuse it).
func (c *Conn) enqueue(pkt wire.Packet, timeout time.Duration) error {
	select {
	case c.writeCh <- pkt:
		return nil
	case <-c.closed:
		// The packet never entered the queue.
		return fmt.Errorf("%w: %w", ErrNeverSent, c.closeErr())
	default:
	}

	if timeout <= 0 {
		c.met.dropped(dropQueueFull).Inc()
		return ErrQueueFull
	}

	t := time.NewTimer(timeout)
	defer t.Stop()

	select {
	case c.writeCh <- pkt:
		return nil
	case <-t.C:
		c.met.dropped(dropQueueFull).Inc()
		return ErrQueueFull
	case <-c.closed:
		return fmt.Errorf("%w: %w", ErrNeverSent, c.closeErr())
	}
}

// writeLoop drains the write queue, batching packets into a single
// vectored write up to the write buffer size.
// A panic (pool, metrics, config source) terminates the connection,
// never the process.
func (c *Conn) writeLoop() {
	defer safe.Recover(c.log, "conn writer", func(r any) { c.close("panic", safe.Err(r)) })

	var (
		hdrs   [][wire.HeaderSize]byte
		bufs   net.Buffers
		pay    []wire.Packet
		wArmed time.Time // armed write deadline (bounded-slack re-arming)
	)

	for {
		var first wire.Packet
		select {
		case first = <-c.writeCh:
		case <-c.closed:
			c.drainWriteQueue()
			return
		}

		bufs = bufs[:0]
		pay = pay[:0]
		pay = append(pay, first)
		total := wire.HeaderSize + len(first.Payload)
		limit := c.cfg.GetWriteBufferSize()

	gather:
		for total < limit {
			select {
			case next := <-c.writeCh:
				pay = append(pay, next)
				total += wire.HeaderSize + len(next.Payload)
			default:
				break gather
			}
		}

		c.markPicked(pay)

		if cap(hdrs) < len(pay) {
			hdrs = make([][wire.HeaderSize]byte, len(pay))
		}

		hdrs = hdrs[:len(pay)]
		for i, p := range pay {
			wire.PutHeader(hdrs[i][:], p.Header)

			bufs = append(bufs, hdrs[i][:])
			if len(p.Payload) > 0 {
				bufs = append(bufs, p.Payload)
			}
		}

		// Re-arm the write deadline only when it has drifted below the
		// batch's full budget: a blocked write is detected within
		// [budget, 1.5×budget], and steady traffic touches the socket
		// deadline once per half budget instead of once per batch.
		if budget := c.cfg.GetWriteTimeout(); budget > 0 {
			if now := time.Now(); wArmed.Before(now.Add(budget)) {
				wArmed = now.Add(budget + budget/2)
				_ = c.nc.SetWriteDeadline(wArmed)
			}
		} else if !wArmed.IsZero() {
			wArmed = time.Time{}
			_ = c.nc.SetWriteDeadline(wArmed)
		}

		n, err := bufs.WriteTo(c.nc)
		c.met.packetsOut.Add(uint64(len(pay)))
		c.met.bytesOut.Add(uint64(n))

		if err != nil {
			// Downgrade packets the socket provably never took before
			// the close classifies and rejects the waiters.
			c.unmarkUnwritten(pay, n)
			c.close(writeCloseReason(err), err)
			c.drainWriteQueue()

			return
		}
	}
}

// markPicked records that the writer took these packets into a write:
// from here on their loss classifies as "sent" unless a failed write
// proves otherwise (uncertain ⇒ sent).
func (c *Conn) markPicked(pkts []wire.Packet) {
	c.mu.Lock()
	for _, p := range pkts {
		if p.Seq == 0 {
			continue // notifications and control carry no pending entry
		}

		if cl, ok := c.pending[pendingKey(p.Type, p.Seq)]; ok && !cl.tomb {
			cl.picked = true
		}
	}
	c.mu.Unlock()
}

// unmarkUnwritten reverts the picked mark of packets lying entirely at
// or beyond the byte count a failed vectored write accepted: those
// provably never reached the network. The straddling packet and
// everything before it stay classified as sent.
func (c *Conn) unmarkUnwritten(pkts []wire.Packet, accepted int64) {
	c.mu.Lock()

	off := int64(0)
	for _, p := range pkts {
		if off >= accepted && p.Seq != 0 {
			if cl, ok := c.pending[pendingKey(p.Type, p.Seq)]; ok && !cl.tomb {
				cl.picked = false
			}
		}

		off += int64(wire.HeaderSize + len(p.Payload))
	}
	c.mu.Unlock()
}

func (c *Conn) drainWriteQueue() {
	for {
		select {
		case <-c.writeCh:
		default:
			return
		}
	}
}

func writeCloseReason(err error) string {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		// Slow reader on the other side.
		return "dropped"
	}

	if errors.Is(err, io.EOF) || errors.Is(err, syscall.EPIPE) || errors.Is(err, syscall.ECONNRESET) {
		return reasonPeerClosed
	}

	return reasonPeerClosed
}
