// Per-event metric recording strategies, benchmarked against each
// other. These informed two refactors:
// conn's drop counters moved from a mutex+map cache to an enum-indexed
// array, and dispatch's retry counters moved into pre-resolved
// per-shard state. Kept here so future changes can be re-measured:
//
//	go test -bench . -benchmem ./metrics/adv/
//
// Strategies:
//  1. direct: a pre-resolved counter handle — the floor.
//  2. getorcreate: VictoriaMetrics GetOrCreateCounter with a prebuilt
//     name — the pure map+mutex cost.
//  3. adapter: Registry.Counter(name, labels) per call — label
//     chaining plus GetOrCreate.
//  4. labelledcache: a mutex+map cache in front of resolved handles
//     (the former connMetrics.labelled pattern).
//  5. lazyonce / lazyatomic: a fixed handle behind sync.Once or
//     atomic.Pointer (lazy New*).
//  6. enumarray: a fixed array indexed by a small enum (reason-style
//     closed label sets).
package adv_test

import (
	"strconv"
	"sync"
	"sync/atomic"
	"testing"

	vm "github.com/VictoriaMetrics/metrics"
	advset "github.com/adventures-team/go-adv-metrics/set"

	libmetrics "github.com/adventures-team/go-iprotoconn/metrics"
	adv "github.com/adventures-team/go-iprotoconn/metrics/adv"
)

const (
	benchAddr       = "10.0.0.1:3300"
	labelServer     = "server"
	labelRetryType  = "retry_type"
	valueIdle       = "idle_timeout"
	retryTypeValue  = "regular"
	counterSuffixed = `_total{server="10.0.0.1:3300"}`
)

// ---- 1. direct pre-resolved handle (current hot path) ----

func BenchmarkDirectInc(b *testing.B) {
	set := vm.NewSet()
	c := set.NewCounter("bench_direct" + counterSuffixed)
	b.ReportAllocs()

	for b.Loop() {
		c.Inc()
	}
}

func BenchmarkDirectIncParallel(b *testing.B) {
	set := vm.NewSet()
	c := set.NewCounter("bench_directp" + counterSuffixed)
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			c.Inc()
		}
	})
}

// ---- 2. GetOrCreate with a prebuilt name (pure map cost) ----

func BenchmarkGetOrCreateInc(b *testing.B) {
	set := vm.NewSet()
	name := "bench_goc" + counterSuffixed
	b.ReportAllocs()

	for b.Loop() {
		set.GetOrCreateCounter(name).Inc()
	}
}

func BenchmarkGetOrCreateIncParallel(b *testing.B) {
	set := vm.NewSet()
	name := "bench_gocp" + counterSuffixed
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			set.GetOrCreateCounter(name).Inc()
		}
	})
}

// ---- 3. full adapter resolution per call (label chaining included) ----

func BenchmarkAdapterResolveInc(b *testing.B) {
	reg := adv.NewRegistry(advset.New())
	labels := libmetrics.Labels{
		libmetrics.L(labelServer, benchAddr),
		libmetrics.L(labelRetryType, retryTypeValue),
	}
	b.ReportAllocs()

	for b.Loop() {
		reg.Counter("bench_adapter_total", labels).Inc()
	}
}

func BenchmarkAdapterResolveIncParallel(b *testing.B) {
	reg := adv.NewRegistry(advset.New())
	labels := libmetrics.Labels{
		libmetrics.L(labelServer, benchAddr),
		libmetrics.L(labelRetryType, retryTypeValue),
	}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			reg.Counter("bench_adapterp_total", labels).Inc()
		}
	})
}

// ---- 4. mutex+map cache (the former connMetrics.labelled pattern) ----

type labelledCache struct {
	set *vm.Set

	mu sync.Mutex
	m  map[string]*vm.Counter
}

func (lc *labelledCache) counter(name, value string) *vm.Counter {
	key := name + "\x00" + value

	lc.mu.Lock()
	defer lc.mu.Unlock()

	if c, ok := lc.m[key]; ok {
		return c
	}

	c := lc.set.NewCounter(name + `{reason="` + value + `"}`)
	lc.m[key] = c

	return c
}

func BenchmarkLabelledCacheInc(b *testing.B) {
	lc := &labelledCache{set: vm.NewSet(), m: map[string]*vm.Counter{}}
	b.ReportAllocs()

	for b.Loop() {
		lc.counter("bench_lc_total", valueIdle).Inc()
	}
}

func BenchmarkLabelledCacheIncParallel(b *testing.B) {
	lc := &labelledCache{set: vm.NewSet(), m: map[string]*vm.Counter{}}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			lc.counter("bench_lcp_total", valueIdle).Inc()
		}
	})
}

// ---- 5. lazy fixed handles ----

type lazyOnce struct {
	once sync.Once
	c    *vm.Counter
	set  *vm.Set
	name string
}

func (l *lazyOnce) inc() {
	l.once.Do(func() { l.c = l.set.NewCounter(l.name) })
	l.c.Inc()
}

func BenchmarkLazyOnceInc(b *testing.B) {
	l := &lazyOnce{set: vm.NewSet(), name: "bench_once" + counterSuffixed}
	b.ReportAllocs()

	for b.Loop() {
		l.inc()
	}
}

func BenchmarkLazyOnceIncParallel(b *testing.B) {
	l := &lazyOnce{set: vm.NewSet(), name: "bench_oncep" + counterSuffixed}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l.inc()
		}
	})
}

type lazyAtomic struct {
	p    atomic.Pointer[vm.Counter]
	mu   sync.Mutex
	set  *vm.Set
	name string
}

func (l *lazyAtomic) inc() {
	c := l.p.Load()
	if c == nil {
		l.mu.Lock()
		if c = l.p.Load(); c == nil {
			c = l.set.NewCounter(l.name)
			l.p.Store(c)
		}
		l.mu.Unlock()
	}

	c.Inc()
}

func BenchmarkLazyAtomicInc(b *testing.B) {
	l := &lazyAtomic{set: vm.NewSet(), name: "bench_atomic" + counterSuffixed}
	b.ReportAllocs()

	for b.Loop() {
		l.inc()
	}
}

func BenchmarkLazyAtomicIncParallel(b *testing.B) {
	l := &lazyAtomic{set: vm.NewSet(), name: "bench_atomicp" + counterSuffixed}
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			l.inc()
		}
	})
}

// ---- 6. enum-indexed fixed array (reason-style closed label sets) ----

const numBenchReasons = 12

type enumArray struct {
	counters [numBenchReasons]*vm.Counter
}

func newEnumArray(set *vm.Set, prefix string) *enumArray {
	ea := &enumArray{}
	for i := range ea.counters {
		ea.counters[i] = set.NewCounter(prefix + `{reason="r` + strconv.Itoa(i) + `"}`)
	}

	return ea
}

func BenchmarkEnumArrayInc(b *testing.B) {
	ea := newEnumArray(vm.NewSet(), "bench_enum_total")
	b.ReportAllocs()

	i := 0

	for b.Loop() {
		ea.counters[i%numBenchReasons].Inc()
		i++
	}
}

func BenchmarkEnumArrayIncParallel(b *testing.B) {
	ea := newEnumArray(vm.NewSet(), "bench_enump_total")
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			ea.counters[i%numBenchReasons].Inc()
			i++
		}
	})
}

// ---- construction cost: resolving one connection's fixed handles ----

func BenchmarkPerConnResolve8(b *testing.B) {
	reg := adv.NewRegistry(advset.New())
	names := [8]string{
		"iproto_packets_total", "iproto_packets_total2",
		"iproto_bytes_total", "iproto_bytes_total2",
		"iproto_unmatched_packets_total", "iproto_speculative_waste_total",
		"iproto_cancels_sent_total", "iproto_cancels_received_total",
	}
	b.ReportAllocs()

	i := 0

	for b.Loop() {
		// A distinct server label per iteration simulates a fresh
		// connection.
		addr := "10.0.0.1:" + strconv.Itoa(i%50000)
		labels := libmetrics.Labels{libmetrics.L(labelServer, addr)}

		for _, n := range names {
			reg.Counter(n, labels)
		}
		i++
	}
}
