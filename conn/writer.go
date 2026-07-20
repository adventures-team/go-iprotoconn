package conn

import (
	"errors"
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
		return c.closeErr()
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
		return c.closeErr()
	}
}

// writeLoop drains the write queue, batching packets into a single
// vectored write up to the write buffer size.
// A panic (pool, metrics, config source) terminates the connection,
// never the process.
func (c *Conn) writeLoop() {
	defer safe.Recover(c.log, "conn writer", func(r any) { c.close("panic", safe.Err(r)) })

	var (
		hdrs [][wire.HeaderSize]byte
		bufs net.Buffers
		pay  []wire.Packet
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

		_ = c.nc.SetWriteDeadline(time.Now().Add(c.cfg.GetWriteTimeout()))
		n, err := bufs.WriteTo(c.nc)
		c.met.packetsOut.Add(uint64(len(pay)))
		c.met.bytesOut.Add(uint64(n))

		if err != nil {
			c.close(writeCloseReason(err), err)
			c.drainWriteQueue()

			return
		}
	}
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
