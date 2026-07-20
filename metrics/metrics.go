// Package metrics defines the narrow, dependency-free recording
// interface the library instruments against: counters, latency
// histograms and callback gauges resolved through a Registry. Names and
// label sets follow Prometheus conventions (iproto_packets_total,
// iproto_connections_closed_total, iproto_retries_total, …). Adapters
// such as metrics/adv map the interface onto a concrete backend; the
// export lifecycle stays with the application.
package metrics

import "time"

// Label is one name/value dimension.
type Label struct{ Name, Value string }

// Labels is an ordered label set.
type Labels []Label

// L is a literal-construction helper: metrics.L("server", addr).
func L(name, value string) Label { return Label{Name: name, Value: value} }

// Counter is a monotonically increasing value.
type Counter interface {
	Inc()
	Add(n uint64)
}

// Histogram observes a distribution (latencies, in seconds).
type Histogram interface {
	Observe(seconds float64)
	ObserveSince(t time.Time)
}

// Registry resolves metric handles. Handle resolution happens at
// construction or topology-change time; hot paths touch only resolved
// handles.
type Registry interface {
	Counter(name string, labels Labels) Counter
	Histogram(name string, labels Labels) Histogram
	GaugeFunc(name string, labels Labels, f func() float64)
}

// Nop is the default Registry when none is supplied.
var Nop Registry = nopRegistry{}

type nopRegistry struct{}

func (nopRegistry) Counter(string, Labels) Counter           { return nopCounter{} }
func (nopRegistry) Histogram(string, Labels) Histogram       { return nopHistogram{} }
func (nopRegistry) GaugeFunc(string, Labels, func() float64) {}

type nopCounter struct{}

func (nopCounter) Inc()       {}
func (nopCounter) Add(uint64) {}

type nopHistogram struct{}

func (nopHistogram) Observe(float64)        {}
func (nopHistogram) ObserveSince(time.Time) {}
