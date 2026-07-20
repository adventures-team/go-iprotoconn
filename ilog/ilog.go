// Package ilog integrates the library with log/slog: a stderr default
// handler whose minimum level is read live from configuration, a
// throttling handler that bounds packet-rate events to one record per
// interval per (event, server, message type) key with a suppressed
// count, the debug payload hex dump, and the conventional attribute
// constructors used as throttle keys.
package ilog

import (
	"context"
	"encoding/hex"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"
)

// Config is the layer-A interface ilog consumes, read on the fly.
type Config interface {
	GetLogLevel() slog.Level
	GetLogThrottleInterval() time.Duration
	GetDebugPayloadMaxLength() int
}

// Conventional attribute keys; records carrying them are throttled per
// (event, server, message_type) key.
const (
	KeyEvent   = "event"
	KeyServer  = "server"
	KeyMsgType = "message_type"
)

// Event tags a record with its event type (the primary throttle key).
func Event(name string) slog.Attr { return slog.String(KeyEvent, name) }

// Server tags a record with the peer address.
func Server(addr string) slog.Attr { return slog.String(KeyServer, addr) }

// MsgType tags a record with the iproto message type.
func MsgType(typ uint32) slog.Attr { return slog.Uint64(KeyMsgType, uint64(typ)) }

// Hex renders a debug hex dump of payload, truncated to
// GetDebugPayloadMaxLength with a truncation indicator.
func Hex(payload []byte, cfg Config) slog.Attr {
	maxLen := cfg.GetDebugPayloadMaxLength()
	if maxLen <= 0 || len(payload) <= maxLen {
		return slog.String("payload", hex.EncodeToString(payload))
	}

	return slog.String("payload",
		fmt.Sprintf("%s... (%d bytes total)", hex.EncodeToString(payload[:maxLen]), len(payload)))
}

// Default returns the fallback logger: a stderr text handler whose
// minimum level is read live from cfg on every record.
func Default(cfg Config) *slog.Logger {
	h := slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: liveLevel{cfg}})
	return slog.New(h)
}

type liveLevel struct{ cfg Config }

func (l liveLevel) Level() slog.Level { return l.cfg.GetLogLevel() }

// Throttle wraps h with per-event log throttling: for each
// (event, server, message_type) key at most one record per throttle
// interval is emitted, carrying suppressed=N for the records dropped
// since the previous emission. Records without an event attribute pass
// through unthrottled. Counters are the caller's responsibility and are
// incremented regardless of suppression.
func Throttle(h slog.Handler, cfg Config) slog.Handler {
	return &throttleHandler{next: h, cfg: cfg,
		shared: &throttleShared{seen: make(map[throttleKey]*throttleState)}}
}

type throttleKey struct {
	event   string
	server  string
	msgType uint64
	level   slog.Level
}

type throttleState struct {
	last       time.Time
	suppressed int
}

type throttleShared struct {
	mu   sync.Mutex
	seen map[throttleKey]*throttleState
}

type throttleHandler struct {
	next   slog.Handler
	cfg    Config
	shared *throttleShared
}

func (t *throttleHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return t.next.Enabled(ctx, level)
}

func (t *throttleHandler) Handle(ctx context.Context, r slog.Record) error {
	key := throttleKey{level: r.Level}
	r.Attrs(func(a slog.Attr) bool {
		switch a.Key {
		case KeyEvent:
			key.event = a.Value.String()
		case KeyServer:
			key.server = a.Value.String()
		case KeyMsgType:
			key.msgType = a.Value.Uint64()
		}

		return true
	})

	if key.event == "" {
		return t.next.Handle(ctx, r)
	}

	interval := t.cfg.GetLogThrottleInterval()
	sh := t.shared
	sh.mu.Lock()

	st, ok := sh.seen[key]
	if !ok {
		st = &throttleState{}
		sh.seen[key] = st
	}

	now := time.Now()
	if interval > 0 && now.Sub(st.last) < interval {
		st.suppressed++
		sh.mu.Unlock()

		return nil
	}

	suppressed := st.suppressed
	st.suppressed = 0
	st.last = now
	sh.mu.Unlock()

	if suppressed > 0 {
		r.AddAttrs(slog.Int("suppressed", suppressed))
	}

	return t.next.Handle(ctx, r)
}

func (t *throttleHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return &throttleHandler{next: t.next.WithAttrs(attrs), cfg: t.cfg, shared: t.shared}
}

func (t *throttleHandler) WithGroup(name string) slog.Handler {
	return &throttleHandler{next: t.next.WithGroup(name), cfg: t.cfg, shared: t.shared}
}

// fallbackConfig carries the fixed defaults used when no
// configuration-backed logger is supplied: warning level, one-minute
// throttling, 256-byte hex dumps.
type fallbackConfig struct{}

func (fallbackConfig) GetLogLevel() slog.Level               { return slog.LevelWarn }
func (fallbackConfig) GetLogThrottleInterval() time.Duration { return time.Minute }
func (fallbackConfig) GetDebugPayloadMaxLength() int         { return 256 }

var (
	fallbackOnce   sync.Once
	fallbackLogger *slog.Logger
)

// DefaultThrottled returns the library's fallback logger — stderr text
// at warning level with the standard per-event throttling — used by
// constructors when the caller supplies none. Without throttling, a
// packet-rate anomaly (an unhandled message type, a flood of unmatched
// packets) would generate unbounded log volume. The logger is a
// process-wide singleton so the throttle state is shared.
func DefaultThrottled() *slog.Logger {
	fallbackOnce.Do(func() {
		cfg := fallbackConfig{}
		fallbackLogger = slog.New(Throttle(Default(cfg).Handler(), cfg))
	})

	return fallbackLogger
}
