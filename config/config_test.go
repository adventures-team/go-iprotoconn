package config

import (
	"context"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
)

type fakeSource map[string]string

func (f fakeSource) GetString(p, d string) string {
	if v, ok := f[p]; ok {
		return v
	}
	return d
}
func (f fakeSource) GetStringIfExists(p string) (string, bool) { v, ok := f[p]; return v, ok }
func (f fakeSource) GetInt(p string, d int) int {
	if v, ok := f[p]; ok {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return d
}
func (f fakeSource) GetBool(p string, d bool) bool {
	if v, ok := f[p]; ok {
		return v == "true" || v == "1"
	}
	return d
}
func (f fakeSource) GetDuration(p string, d time.Duration) time.Duration {
	if v, ok := f[p]; ok {
		if dur, err := time.ParseDuration(v); err == nil {
			return dur
		}
	}
	return d
}
func (f fakeSource) GetFloat(p string, d float64) float64 {
	if v, ok := f[p]; ok {
		if x, err := strconv.ParseFloat(v, 64); err == nil {
			return x
		}
	}
	return d
}
func (f fakeSource) GetStrings(p string, d []string) []string {
	if v, ok := f[p]; ok {
		if v == "" {
			return nil
		}
		parts := strings.Split(v, ",")
		for i := range parts {
			parts[i] = strings.TrimSpace(parts[i])
		}
		return parts
	}
	return d
}

func TestDefaults(t *testing.T) {
	src := fakeSource{}
	cc := ForConn(src)
	if cc.GetIdleTimeout() != DefaultIdleTimeout {
		t.Fatalf("idle default = %v", cc.GetIdleTimeout())
	}
	if cc.GetMaxPacketSize() != 1<<20 {
		t.Fatalf("max packet default = %d", cc.GetMaxPacketSize())
	}
	sc := ForServer(src)
	if sc.GetHandlerSaturationPolicy() != "pause" {
		t.Fatalf("saturation default = %q", sc.GetHandlerSaturationPolicy())
	}
	dc := ForDispatch(src)
	if dc.GetRequestTimeout() != 500*time.Millisecond || dc.GetMaxTries() != 3 {
		t.Fatal("dispatch defaults wrong")
	}
	if got := dc.GetRetryFlags(); len(got) != 1 || got[0] != "safe" {
		t.Fatalf("retry flags default = %v", got)
	}
	kc := ForCluster(src)
	if !kc.GetMasterFallback() {
		t.Fatal("master fallback must default to enabled")
	}
	if kc.GetEagerDial() {
		t.Fatal("eager dial must default to off")
	}
	if !ForCluster(fakeSource{"/eager-dial": "true"}).GetEagerDial() {
		t.Fatal("/eager-dial not read")
	}
	bc := ForBreaker(src)
	if bc.GetBreakerWindow() != 20 {
		t.Fatal("breaker window default")
	}
}

func TestOverrides(t *testing.T) {
	src := fakeSource{
		"/request-timeout": "2s",
		"/max-tries":       "5",
		"/idle-timeout":    "0s",
		"/master-fallback": "false",
		"/retry-flags":     "safe,early",
	}
	if d := ForDispatch(src).GetRequestTimeout(); d != 2*time.Second {
		t.Fatalf("timeout = %v", d)
	}
	if n := ForDispatch(src).GetMaxTries(); n != 5 {
		t.Fatalf("tries = %d", n)
	}
	if d := ForConn(src).GetIdleTimeout(); d != 0 {
		t.Fatalf("idle = %v", d)
	}
	if ForCluster(src).GetMasterFallback() {
		t.Fatal("fallback should be disabled")
	}
	if got := ForDispatch(src).GetRetryFlags(); len(got) != 2 {
		t.Fatalf("flags = %v", got)
	}
}

func TestTopologyShards(t *testing.T) {
	src := fakeSource{
		"/shards/1/masters":   "m1:1,m2:2",
		"/shards/1/masters/2": "m3:3", // lower-priority group
		"/shards/1/replicas":  "r1:1",
		"/shards/2/masters":   "m4:4",
	}
	top, err := NewTopologyProvider(src).Topology()
	if err != nil {
		t.Fatal(err)
	}
	if len(top.Shards) != 2 {
		t.Fatalf("shards = %d", len(top.Shards))
	}
	s1 := top.Shards[0]
	if len(s1.Masters) != 2 || len(s1.Masters[0]) != 2 || s1.Masters[1][0] != "m3:3" {
		t.Fatalf("shard 1 masters = %+v", s1.Masters)
	}
	if len(s1.Replicas) != 1 || s1.Replicas[0][0] != "r1:1" {
		t.Fatalf("shard 1 replicas = %+v", s1.Replicas)
	}
}

func TestTopologyShorthand(t *testing.T) {
	src := fakeSource{"/masters": "a:1", "/replicas": "b:2"}
	top, err := NewTopologyProvider(src).Topology()
	if err != nil {
		t.Fatal(err)
	}
	if len(top.Shards) != 1 || top.Shards[0].Masters[0][0] != "a:1" {
		t.Fatalf("topology = %+v", top)
	}
}

func TestTopologyEmpty(t *testing.T) {
	if _, err := NewTopologyProvider(fakeSource{}).Topology(); err == nil {
		t.Fatal("expected ErrNoTopology")
	}
}

// subSource adds the Subscribable capability to fakeSource.
type subSource struct {
	mu sync.Mutex
	fakeSource
	subs []chan<- struct{}
}

func (s *subSource) GetStrings(p string, d []string) []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.fakeSource.GetStrings(p, d)
}

func (*subSource) SubscribeChan(string, chan<- struct{}) error { return nil }
func (*subSource) UnsubscribeChan(string, chan<- struct{})     {}
func (s *subSource) SubscribeChanSubtree(_ string, ch chan<- struct{}) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs = append(s.subs, ch)
	return nil
}
func (*subSource) UnsubscribeChanSubtree(string, chan<- struct{}) {}

func (s *subSource) set(k, v string) {
	s.mu.Lock()
	s.fakeSource[k] = v
	seen := map[chan<- struct{}]bool{}
	for _, ch := range s.subs {
		if seen[ch] {
			continue
		}
		seen[ch] = true
		select {
		case ch <- struct{}{}:
		default:
		}
	}
	s.mu.Unlock()
}

func TestTopologyWatch(t *testing.T) {
	src := &subSource{fakeSource: fakeSource{"/masters": "a:1"}}
	tp := NewTopologyProvider(src)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	ch := tp.Watch(ctx)
	if ch == nil {
		t.Fatal("Watch returned nil for a Subscribable source")
	}
	src.set("/masters", "a:1,b:2")
	select {
	case top := <-ch:
		if len(top.Shards[0].Masters[0]) != 2 {
			t.Fatalf("topology = %+v", top)
		}
	case <-time.After(time.Second):
		t.Fatal("no topology emitted")
	}
}

func TestWatchNilWithoutSubscribable(t *testing.T) {
	if ch := NewTopologyProvider(fakeSource{}).Watch(context.Background()); ch != nil {
		t.Fatal("Watch must return nil without Subscribe* methods")
	}
}
