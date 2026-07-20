package adv

import (
	"bytes"
	"strings"
	"testing"

	advmetricsset "github.com/adventures-team/go-adv-metrics/set"

	"github.com/adventures-team/go-iprotoconn/metrics"
)

func TestRegistry(t *testing.T) {
	set := advmetricsset.New()
	reg := NewRegistry(set)

	c := reg.Counter("iproto_packets_total", metrics.Labels{
		metrics.L("server", "10.0.0.1:3300"), metrics.L("direction", "inbound")})
	c.Inc()
	c.Add(2)
	reg.GaugeFunc("iproto_active_connections",
		metrics.Labels{metrics.L("server", "10.0.0.1:3300")},
		func() float64 { return 7 })
	h := reg.Histogram("iproto_request_duration_seconds",
		metrics.Labels{metrics.L("shard", "1")})
	h.Observe(0.05)

	var buf bytes.Buffer
	set.WritePrometheus(&buf)
	out := buf.String()
	if !strings.Contains(out, `iproto_packets_total{server="10.0.0.1:3300",direction="inbound"} 3`) {
		t.Fatalf("counter missing:\n%s", out)
	}
	if !strings.Contains(out, `iproto_active_connections{server="10.0.0.1:3300"} 7`) {
		t.Fatalf("gauge missing:\n%s", out)
	}
	if !strings.Contains(out, "iproto_request_duration_seconds") ||
		!strings.Contains(out, "vmrange") {
		t.Fatalf("vmrange histogram missing:\n%s", out)
	}
}
