package conn

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"

	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/internal/safe"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// readLoop is the persistent reader: framing, control handling, pending
// matching and inbound dispatch.
// A panic anywhere in it (framing, an Admit hook, a metrics registry, a
// log handler) terminates this connection, never the process: mid-frame
// stream state is unrecoverable, and pending calls reject cleanly.
func (c *Conn) readLoop() {
	defer safe.Recover(c.log, "conn reader", func(r any) { c.close("panic", safe.Err(r)) })

	for {
		lim := wire.Limits{
			IdleTimeout:    c.cfg.GetIdleTimeout(),
			HeaderTimeout:  c.cfg.GetHeaderReadTimeout(),
			PayloadTimeout: c.cfg.GetPayloadReadTimeout(),
			MaxPacketSize:  c.cfg.GetMaxPacketSize(),
			Pool:           c.pool,
		}

		pkt, err := wire.ReadPacket(c.nc, c.br, lim, &c.readArm)
		if err != nil {
			c.close(readCloseReason(err), err)
			return
		}

		c.met.packetsIn.Inc()
		c.met.bytesIn.Add(uint64(wire.HeaderSize) + uint64(len(pkt.Payload)))
		c.handlePacket(pkt)
	}
}

// reasonPeerClosed is the close reason for EOF and broken transports.
const reasonPeerClosed = "peer_closed"

func readCloseReason(err error) string {
	switch {
	case errors.Is(err, wire.ErrIdleTimeout):
		return "idle_timeout"
	case errors.Is(err, wire.ErrHeaderTimeout):
		return "header_timeout"
	case errors.Is(err, wire.ErrPayloadTimeout):
		return "payload_timeout"
	case errors.Is(err, wire.ErrOversized):
		return "oversized_payload"
	case errors.Is(err, io.EOF):
		return reasonPeerClosed
	default:
		return reasonPeerClosed
	}
}

// handlePacket classifies one inbound packet:
// control → internal; seq 0 → notification; pending/tombstone →
// response; attached Inbound → peer-initiated request; else unmatched.
func (c *Conn) handlePacket(pkt wire.Packet) {
	switch {
	case pkt.Type == wire.TypePing:
		if len(pkt.Payload) != 0 {
			c.logMalformed(pkt)
			c.putPayload(pkt)

			return
		}

		c.handlePing()
	case pkt.Type == wire.TypeShutdown:
		if len(pkt.Payload) != 0 {
			c.logMalformed(pkt)
			c.putPayload(pkt)

			return
		}

		c.handleShutdownPacket()
	case pkt.Type == wire.TypeCancel:
		if len(pkt.Payload) != 4 {
			c.logMalformed(pkt)
			c.putPayload(pkt)

			return
		}

		c.handleCancel(binary.LittleEndian.Uint32(pkt.Payload))
		c.putPayload(pkt)
	case wire.IsReserved(pkt.Type):
		// Reserved range: log (throttled) and discard.
		c.log.Error("reserved message type received",
			ilog.Event("reserved_type"), ilog.MsgType(pkt.Type))
		c.putPayload(pkt)
	case pkt.Seq == 0:
		if c.inb != nil {
			c.dispatchInbound(pkt)
			return
		}

		c.unmatched(pkt)
	default:
		if c.completePending(pkt) {
			return
		}

		if c.inb != nil {
			c.dispatchInbound(pkt)
			return
		}

		c.unmatched(pkt)
	}
}

// completePending matches a response against the pending store; a
// tombstone hit is discarded silently with a statistic.
// On a live hit the payload ownership transfers to the waiter.
func (c *Conn) completePending(pkt wire.Packet) bool {
	k := pendingKey(pkt.Type, pkt.Seq)

	c.mu.Lock()

	cl, ok := c.pending[k]
	if !ok {
		c.mu.Unlock()
		return false
	}

	if cl.tomb {
		// At most one response per request: the tombstone has
		// served its purpose and is released immediately, not at sweep.
		delete(c.pending, k)
		c.tombs--
		c.mu.Unlock()
		c.met.specWaste.Inc()
		c.log.Debug("late response discarded via tombstone",
			ilog.MsgType(pkt.Type), slog.Uint64("seq", uint64(pkt.Seq)))
		c.putPayload(pkt)

		return true
	}

	delete(c.pending, k)
	c.inFlight--
	c.mu.Unlock()

	cl.payload = pkt.Payload
	close(cl.done)

	return true
}

// dispatchInbound admits the packet (synchronously, so an Admitter can
// pause the reader or shed) and then runs the attached Inbound on its
// own goroutine, keeping the reader free for control messages. The
// per-request context is cancellable via a received Cancel and via
// connection close.
func (c *Conn) dispatchInbound(pkt wire.Packet) {
	if adm, ok := c.inb.(Admitter); ok {
		if err := adm.Admit(c.baseCtx); err != nil {
			c.met.dropped(dropHandlerSaturated).Inc()
			c.log.Warn("inbound packet shed: handlers saturated",
				ilog.Event("handler_saturated"), ilog.MsgType(pkt.Type))
			c.putPayload(pkt)

			return
		}
	}

	ctx, cancel := context.WithCancel(c.baseCtx)

	var respond func(payload []byte) error

	c.mu.Lock()
	c.inHandlers++ // graceful shutdown drains running handlers

	if pkt.Seq != 0 {
		c.inReqs[pkt.Seq] = cancel
	}
	c.mu.Unlock()

	if pkt.Seq != 0 {
		typ, seq := pkt.Type, pkt.Seq
		respond = func(payload []byte) error {
			// Response echoes the request's type and seq.
			out := wire.Packet{Header: wire.Header{Type: typ, Len: uint32(len(payload)), Seq: seq}, Payload: payload}
			return c.enqueue(out, c.cfg.GetWriteTimeout())
		}
	}

	go func() {
		defer func() {
			c.mu.Lock()
			c.inHandlers--

			if pkt.Seq != 0 {
				delete(c.inReqs, pkt.Seq)
			}
			c.mu.Unlock()

			cancel()
			c.putPayload(pkt)
		}()
		// A panicking handler costs this request only (no response is
		// sent, the caller times out); the connection stays open. This
		// guarantee holds with or without the Recover middleware.
		defer safe.Recover(c.log, "inbound handler", nil)

		c.inb.HandlePacket(ctx, pkt, c, respond)
	}()
}

// handleCancel aborts the matching in-flight inbound request received
// on this same connection.
func (c *Conn) handleCancel(seq uint32) {
	c.met.cancelsRecv.Inc()
	c.mu.Lock()
	cancel, ok := c.inReqs[seq]
	c.mu.Unlock()

	if !ok {
		// Usually the response and the cancel raced.
		c.log.Error("cancel for unknown sequence number",
			ilog.Event("cancel_unknown"), slog.Uint64("seq", uint64(seq)))

		return
	}

	cancel()
}

func (c *Conn) handleShutdownPacket() {
	c.peerShutOnce.Do(func() { close(c.peerShutdown) })
	c.mu.Lock()
	shutting := c.shutting
	c.mu.Unlock()

	if shutting {
		return // we initiated; the peer's packet is our acknowledgement
	}

	if !c.cfg.GetNetworkShutdownEnabled() {
		// Disabled by default: ignore and keep operating.
		c.log.Error("network shutdown packet ignored (disabled)",
			ilog.Event("shutdown_ignored"))

		return
	}

	go func() { _ = c.Shutdown(context.Background()) }()
}

// unmatched discards a packet that matched nothing: throttled error
// log plus counter; the connection stays open.
func (c *Conn) unmatched(pkt wire.Packet) {
	c.met.unmatched.Inc()
	c.log.Error("unmatched inbound packet discarded",
		ilog.Event("unmatched"), ilog.MsgType(pkt.Type),
		slog.Uint64("seq", uint64(pkt.Seq)), slog.Int("len", len(pkt.Payload)))
	c.putPayload(pkt)
}

func (c *Conn) logMalformed(pkt wire.Packet) {
	c.log.Error("malformed control packet discarded",
		ilog.Event("malformed_control"), ilog.MsgType(pkt.Type),
		slog.Int("len", len(pkt.Payload)))
}

func (c *Conn) putPayload(pkt wire.Packet) {
	if pkt.Payload != nil {
		c.pool.Put(pkt.Payload)
	}
}
