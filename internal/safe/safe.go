// Package safe centralizes panic containment for library goroutines and
// user-supplied callbacks. The library's availability contract is that
// a panic — in a handler, a classifier, a config Source, a metrics
// registry, a dialer — may cost a request or a connection, but never
// the process: clients and servers carry thousands of users and
// possibly state, so losing connections is always preferable to
// crashing.
package safe

import (
	"fmt"
	"log/slog"
	"runtime/debug"
)

// Recover is deferred at the top of library goroutines:
//
//	defer safe.Recover(log, "conn reader", func(r any) { c.close("panic", safe.Err(r)) })
//
// On panic it logs the value and stack via log (if non-nil) and then
// runs onPanic (if non-nil). Both the log handler and onPanic are
// themselves guarded: a panicking logger or cleanup cannot re-crash.
func Recover(log *slog.Logger, in string, onPanic func(r any)) {
	r := recover() //nolint:revive // called via defer by design: `defer safe.Recover(...)`
	if r == nil {
		return
	}

	Log(log, in, r)

	if onPanic != nil {
		func() {
			defer func() { _ = recover() }()

			onPanic(r)
		}()
	}
}

// Log reports an already-recovered panic with its stack trace, guarding
// against a panicking slog handler.
func Log(log *slog.Logger, in string, r any) {
	if log == nil {
		return
	}

	defer func() { _ = recover() }()

	log.Error("panic recovered",
		slog.String("in", in),
		slog.Any("panic", r),
		slog.String("stack", string(debug.Stack())))
}

// Call runs f, containing any panic; it reports whether f completed
// without panicking.
func Call(log *slog.Logger, in string, f func()) (ok bool) {
	defer Recover(log, in, nil)

	f()

	return true
}

// Err converts a recovered value into an error.
func Err(r any) error { return fmt.Errorf("panic: %v", r) }
