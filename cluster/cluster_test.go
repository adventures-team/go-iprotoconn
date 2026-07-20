package cluster

import (
	"testing"
	"time"
)

type testClusterCfg struct {
	freeze   time.Duration
	fallback bool
}

func (c testClusterCfg) GetServerFreezeDuration() time.Duration { return c.freeze }
func (c testClusterCfg) GetMasterFallback() bool                { return c.fallback }
func (testClusterCfg) GetConnectionWaitTimeout() time.Duration  { return time.Second }
func (testClusterCfg) GetFailOnCutoff() bool                    { return false }
func (testClusterCfg) GetRedialInterval() time.Duration         { return 10 * time.Millisecond }
func (testClusterCfg) GetRedialBackoffMultiplier() float64      { return 2 }
func (testClusterCfg) GetMaxRedialInterval() time.Duration      { return 100 * time.Millisecond }
func (testClusterCfg) GetRedialTimeout() time.Duration          { return time.Second }
func (testClusterCfg) GetRedialForever() bool                   { return false }
func (testClusterCfg) GetPreDial() bool                         { return false }

// connCfgStub satisfies conn.Config for dial paths (not exercised here).
type connCfgStub struct{}

func (connCfgStub) GetMaxPacketSize() int                { return 1 << 20 }
func (connCfgStub) GetHeaderReadTimeout() time.Duration  { return time.Second }
func (connCfgStub) GetPayloadReadTimeout() time.Duration { return time.Second }
func (connCfgStub) GetIdleTimeout() time.Duration        { return 0 }
func (connCfgStub) GetPingInterval() time.Duration       { return 0 }
func (connCfgStub) GetPingRateLimit() int                { return 1 }
func (connCfgStub) GetWriteQueueSize() int               { return 8 }
func (connCfgStub) GetWriteBufferSize() int              { return 4096 }
func (connCfgStub) GetWriteTimeout() time.Duration       { return time.Second }
func (connCfgStub) GetMaxInFlight() int                  { return 100 }
func (connCfgStub) GetShutdownTimeout() time.Duration    { return 100 * time.Millisecond }
func (connCfgStub) GetNetworkShutdownEnabled() bool      { return false }
func (connCfgStub) GetConnectTimeout() time.Duration     { return 50 * time.Millisecond }

const replicaAddr = "test-r:1"

func newTestCluster(fallback bool, top Topology) *Cluster {
	c := New(Deps{
		ConnConfig: connCfgStub{},
		Config:     testClusterCfg{freeze: time.Minute, fallback: fallback},
	})
	c.Apply(top)
	return c
}

func TestPickSkipsFrozen(t *testing.T) {
	c := newTestCluster(true, Topology{Shards: []ShardTopology{{
		Masters: [][]string{{"test-a:1", "test-b:1"}},
	}}})
	defer c.Apply(Topology{})

	s1, err := c.Pick(1, Master, nil)
	if err != nil {
		t.Fatal(err)
	}
	s1.MarkError() // freeze + move to tail
	s2, err := c.Pick(1, Master, nil)
	if err != nil {
		t.Fatal(err)
	}
	if s2 == s1 {
		t.Fatal("strict pass returned a frozen server while a healthy one exists")
	}
	// Freeze the second one too: the relaxed pass must still yield one.
	s2.MarkError()
	if _, err := c.Pick(1, Master, nil); err != nil {
		t.Fatal("relaxed pass should allow frozen servers as last resort:", err)
	}
}

func TestPickExclusion(t *testing.T) {
	c := newTestCluster(true, Topology{Shards: []ShardTopology{{
		Masters: [][]string{{"test-x:1", "test-y:1"}},
	}}})
	defer c.Apply(Topology{})

	s1, _ := c.Pick(1, Master, nil)
	s2, err := c.Pick(1, Master, []*Server{s1})
	if err != nil {
		t.Fatal(err)
	}
	if s2 == s1 {
		t.Fatal("exclusion ignored")
	}
	if _, err := c.Pick(1, Master, []*Server{s1, s2}); err == nil {
		t.Fatal("everything excluded must yield ErrNoServers")
	}
}

func TestMasterFallback(t *testing.T) {
	top := Topology{Shards: []ShardTopology{{
		Masters:  [][]string{{"test-m:1"}},
		Replicas: [][]string{{replicaAddr}},
	}}}

	// Fallback enabled (default): a frozen replica falls back to the
	// healthy master in the strict pass.
	c := newTestCluster(true, top)
	r, _ := c.Pick(1, Replica, nil)
	if r.Addr() != replicaAddr {
		t.Fatalf("expected the replica first, got %s", r.Addr())
	}
	r.MarkError()
	got, err := c.Pick(1, Replica, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got.Addr() != "test-m:1" {
		t.Fatalf("expected master fallback, got %s", got.Addr())
	}
	c.Apply(Topology{})

	// Fallback disabled: strict replica-only — the relaxed pass returns
	// the frozen replica, never the master.
	c2 := newTestCluster(false, top)
	defer c2.Apply(Topology{})
	r2, _ := c2.Pick(1, Replica, nil)
	r2.MarkError()
	got2, err := c2.Pick(1, Replica, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got2.Addr() != replicaAddr {
		t.Fatalf("strict replica-only violated: got %s", got2.Addr())
	}
}

func TestApplyPreservesSharedServers(t *testing.T) {
	c := newTestCluster(true, Topology{Shards: []ShardTopology{{
		Masters: [][]string{{"test-keep:1", "test-drop:1"}},
	}}})
	defer c.Apply(Topology{})

	before, _ := registryServer("test-keep:1")
	if before == nil {
		t.Fatal("server not registered")
	}
	c.Apply(Topology{Shards: []ShardTopology{{
		Masters: [][]string{{"test-keep:1", "test-new:1"}},
	}}})
	after, _ := registryServer("test-keep:1")
	if after != before {
		t.Fatal("shared server identity not preserved across Apply")
	}
	if dropped, _ := registryServer("test-drop:1"); dropped != nil {
		t.Fatal("removed server still registered")
	}
	if added, _ := registryServer("test-new:1"); added == nil {
		t.Fatal("added server not registered")
	}
}

func TestShardValidation(t *testing.T) {
	c := newTestCluster(true, Topology{Shards: []ShardTopology{
		{Masters: [][]string{{"test-s1:1"}}},
		{Masters: [][]string{{"test-s2:1"}}},
	}})
	defer c.Apply(Topology{})
	if c.ShardCount() != 2 {
		t.Fatalf("shard count = %d", c.ShardCount())
	}
	if _, err := c.Pick(3, Master, nil); err == nil {
		t.Fatal("out-of-range shard accepted")
	}
	s, err := c.Pick(2, Master, nil)
	if err != nil || s.Addr() != "test-s2:1" {
		t.Fatalf("shard 2 pick: %v %v", s, err)
	}
}

// registryServer peeks into the process-wide registry for tests.
func registryServer(addr string) (*Server, bool) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	s, ok := registry.m[addr]
	return s, ok
}
