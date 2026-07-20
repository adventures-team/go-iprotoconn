package conn

import (
	"math/rand/v2"
	"sync"
	"time"

	"github.com/adventures-team/go-iprotoconn/internal/safe"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// pingState implements the keepalive state machine: any received ping
// acknowledges an outstanding one; only
// response-generating pings are rate-limited; the sender keeps pinging
// each interval while awaiting an acknowledgement.
type pingState struct {
	mu            sync.Mutex
	awaitingSince time.Time // zero = not awaiting an acknowledgement
	lastResponse  time.Time // rate limiting of response-generating pings
}

// pingLoop sends keepalive pings at the configured interval with ±10%
// jitter and closes the connection when no ping arrives within twice
// the interval after the oldest unacknowledged ping. A panic (config
// source) terminates the connection — a connection that cannot ping is
// as good as dead — never the process.
func (c *Conn) pingLoop() {
	defer safe.Recover(c.log, "conn pinger", func(r any) { c.close("panic", safe.Err(r)) })

	for {
		interval := c.cfg.GetPingInterval()
		if interval <= 0 {
			// Disabled; poll for live re-enable.
			select {
			case <-time.After(time.Second):
				continue
			case <-c.closed:
				return
			}
		}

		select {
		case <-time.After(jitter(interval)):
		case <-c.closed:
			return
		}

		c.ping.mu.Lock()

		awaitingSince := c.ping.awaitingSince
		if awaitingSince.IsZero() {
			c.ping.awaitingSince = time.Now()
		}
		c.ping.mu.Unlock()

		if !awaitingSince.IsZero() && time.Since(awaitingSince) > 2*interval {
			c.close("ping_timeout", ErrConnClosed)
			return
		}
		// Re-ping every interval, including while awaiting.
		c.sendPing()
	}
}

// jitter returns d ±10% to avoid phase alignment between peers.
func jitter(d time.Duration) time.Duration {
	f := 0.9 + 0.2*rand.Float64() //nolint:gosec // G404: timer jitter needs no cryptographic randomness
	return time.Duration(float64(d) * f)
}

func (c *Conn) sendPing() {
	pkt := wire.Packet{Header: wire.Header{Type: wire.TypePing, Len: 0, Seq: 0}}
	select { // best-effort: a full queue drops the ping, next interval retries
	case c.writeCh <- pkt:
	default:
	}
}

// handlePing processes a received ping: consumed as an acknowledgement
// when one is awaited (exempt from rate limiting), otherwise answered
// with a ping subject to the 1-per-second response rate limit.
func (c *Conn) handlePing() {
	c.ping.mu.Lock()
	if !c.ping.awaitingSince.IsZero() {
		c.ping.awaitingSince = time.Time{}
		c.ping.mu.Unlock()

		return
	}

	rate := c.cfg.GetPingRateLimit()
	if rate <= 0 {
		rate = 1
	}

	minGap := time.Second / time.Duration(rate)

	now := time.Now()
	if now.Sub(c.ping.lastResponse) < minGap {
		c.ping.mu.Unlock()
		return // silently dropped; normal behavior under the limit
	}

	c.ping.lastResponse = now
	c.ping.mu.Unlock()
	c.sendPing()
}
