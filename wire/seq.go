package wire

import "sync/atomic"

// seq is the single process-wide sequence counter.
var seq atomic.Uint32

// NextSeq returns the next sequence number. It starts at 1, increments
// by 1 per attempt, and wraps past 0xFFFFFFFF back to 1 — it never
// returns 0, which is reserved for notifications and control messages.
func NextSeq() uint32 {
	for {
		if v := seq.Add(1); v != 0 {
			return v
		}
	}
}
