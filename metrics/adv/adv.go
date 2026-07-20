// Package adv adapts the library's metrics.Registry onto
// go-adv-metrics/set: counters and gauges through the
// chained Name builder, histograms via GetOrCreateHistogram —
// VictoriaMetrics vmrange buckets. The export lifecycle stays with the
// application (advmetrics.New + Start/Stop); the Set implements
// advmetrics.PrometheusWriter.
package adv

import (
	"time"

	vm "github.com/VictoriaMetrics/metrics"
	advmetricsset "github.com/adventures-team/go-adv-metrics/set"

	"github.com/adventures-team/go-iprotoconn/metrics"
)

// NewRegistry wraps an advmetricsset.Set as a metrics.Registry.
func NewRegistry(s advmetricsset.Set) metrics.Registry {
	return registry{set: s}
}

type registry struct{ set advmetricsset.Set }

func (r registry) name(name string, labels metrics.Labels) advmetricsset.Name {
	n := r.set.Name(name)
	for _, l := range labels {
		n = n.Str(l.Name, l.Value)
	}

	return n
}

func (r registry) Counter(name string, labels metrics.Labels) metrics.Counter {
	return counter{r.name(name, labels).GetOrCreateCounter()}
}

func (r registry) Histogram(name string, labels metrics.Labels) metrics.Histogram {
	return histogram{r.name(name, labels).GetOrCreateHistogram()}
}

func (r registry) GaugeFunc(name string, labels metrics.Labels, f func() float64) {
	r.name(name, labels).GetOrCreateGauge(f)
}

type counter struct{ c *vm.Counter }

func (c counter) Inc()         { c.c.Inc() }
func (c counter) Add(n uint64) { c.c.Add(int(n)) }

type histogram struct{ h *vm.Histogram }

func (h histogram) Observe(seconds float64)  { h.h.Update(seconds) }
func (h histogram) ObserveSince(t time.Time) { h.h.UpdateDuration(t) }
