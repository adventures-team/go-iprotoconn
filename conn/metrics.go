package conn

import (
	"log/slog"
	"net"

	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/metrics"
)

// dropReason indexes the fixed drop-reason counters. The set is
// closed, so an enum-indexed array replaces the former
// mutex+map cache: recording a drop — which happens exactly when the
// system is under pressure — costs one array index and one atomic add,
// with no lock and no allocation.
type dropReason uint8

const (
	dropQueueFull dropReason = iota
	dropHandlerSaturated
	numDropReasons
)

func (r dropReason) String() string {
	switch r {
	case dropQueueFull:
		return "queue_full"
	case dropHandlerSaturated:
		return "handler_saturated"
	default:
		return "unknown"
	}
}

// connMetrics holds the handles resolved once per connection, so hot
// paths touch only resolved handles. Names and labels follow Prometheus
// conventions (iproto_packets_total{server,direction}, …).
type connMetrics struct {
	reg  metrics.Registry
	addr string

	packetsIn   metrics.Counter
	packetsOut  metrics.Counter
	bytesIn     metrics.Counter
	bytesOut    metrics.Counter
	unmatched   metrics.Counter
	specWaste   metrics.Counter
	cancelsSent metrics.Counter
	cancelsRecv metrics.Counter

	droppedBy [numDropReasons]metrics.Counter
}

func newConnMetrics(reg metrics.Registry, nc net.Conn) connMetrics {
	addr := nc.RemoteAddr().String()
	srv := metrics.L("server", addr)

	m := connMetrics{
		reg:  reg,
		addr: addr,
		packetsIn: reg.Counter("iproto_packets_total",
			metrics.Labels{srv, metrics.L("direction", "inbound")}),
		packetsOut: reg.Counter("iproto_packets_total",
			metrics.Labels{srv, metrics.L("direction", "outbound")}),
		bytesIn: reg.Counter("iproto_bytes_total",
			metrics.Labels{srv, metrics.L("direction", "inbound")}),
		bytesOut: reg.Counter("iproto_bytes_total",
			metrics.Labels{srv, metrics.L("direction", "outbound")}),
		unmatched:   reg.Counter("iproto_unmatched_packets_total", metrics.Labels{srv}),
		specWaste:   reg.Counter("iproto_speculative_waste_total", metrics.Labels{srv}),
		cancelsSent: reg.Counter("iproto_cancels_sent_total", metrics.Labels{srv}),
		cancelsRecv: reg.Counter("iproto_cancels_received_total", metrics.Labels{srv}),
	}
	for r := dropReason(0); r < numDropReasons; r++ {
		m.droppedBy[r] = reg.Counter("iproto_packets_dropped_total",
			metrics.Labels{srv, metrics.L("reason", r.String())})
	}

	return m
}

func (m *connMetrics) dropped(r dropReason) metrics.Counter {
	return m.droppedBy[r]
}

// closed resolves the reason-labelled close counter directly: closing
// happens at most once per connection, so no cache is warranted.
func (m *connMetrics) closed(reason string) metrics.Counter {
	return m.reg.Counter("iproto_connections_closed_total", metrics.Labels{
		metrics.L("server", m.addr), metrics.L("reason", reason)})
}

func ilogServer(nc net.Conn) slog.Attr {
	return ilog.Server(nc.RemoteAddr().String())
}
