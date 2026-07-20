package ilog

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"
	"time"
)

type cfg struct {
	level    slog.Level
	interval time.Duration
	maxLen   int
}

func (c cfg) GetLogLevel() slog.Level               { return c.level }
func (c cfg) GetLogThrottleInterval() time.Duration { return c.interval }
func (c cfg) GetDebugPayloadMaxLength() int         { return c.maxLen }

func TestThrottle(t *testing.T) {
	var buf bytes.Buffer
	h := Throttle(slog.NewTextHandler(&buf, nil), cfg{interval: time.Hour})
	log := slog.New(h)

	for range 5 {
		log.Error("unmatched packet", Event("unmatched"), MsgType(7))
	}
	// Different message type = different throttle key.
	log.Error("unmatched packet", Event("unmatched"), MsgType(8))
	// No event attribute = unthrottled.
	log.Error("plain", slog.Int("n", 1))
	log.Error("plain", slog.Int("n", 2))

	out := buf.String()
	if got := strings.Count(out, "unmatched packet"); got != 2 {
		t.Fatalf("throttled records = %d, want 2\n%s", got, out)
	}
	if got := strings.Count(out, "plain"); got != 2 {
		t.Fatalf("unthrottled records = %d, want 2", got)
	}
}

func TestThrottleSuppressedCount(t *testing.T) {
	var buf bytes.Buffer
	h := Throttle(slog.NewTextHandler(&buf, nil), cfg{interval: 30 * time.Millisecond})
	log := slog.New(h)
	for range 4 {
		log.Error("e", Event("x"))
	}
	time.Sleep(40 * time.Millisecond)
	log.Error("e", Event("x")) // new interval: emitted with suppressed=3
	if !strings.Contains(buf.String(), "suppressed=3") {
		t.Fatalf("missing suppressed count:\n%s", buf.String())
	}
}

func TestHexTruncation(t *testing.T) {
	c := cfg{maxLen: 4}
	a := Hex([]byte{1, 2, 3, 4, 5, 6}, c)
	s := a.Value.String()
	if !strings.Contains(s, "01020304...") || !strings.Contains(s, "6 bytes total") {
		t.Fatalf("hex = %q", s)
	}
	full := Hex([]byte{0xAB}, c)
	if full.Value.String() != "ab" {
		t.Fatalf("hex = %q", full.Value.String())
	}
}
