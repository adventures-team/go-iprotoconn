package cluster

import (
	"context"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// recordDialer counts dials per address; with fail set it refuses
// them, otherwise each dial yields the client end of a net.Pipe whose
// server end is retained for the test to close.
type recordDialer struct {
	mu   sync.Mutex
	fail bool
	n    map[string]int
	srv  []net.Conn
}

func newRecordDialer(fail bool) *recordDialer {
	return &recordDialer{fail: fail, n: make(map[string]int)}
}

func (d *recordDialer) DialContext(_ context.Context, _, addr string) (net.Conn, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.n[addr]++
	if d.fail {
		return nil, errors.New("dial refused (test)")
	}

	c1, c2 := net.Pipe()
	d.srv = append(d.srv, c2)

	return c1, nil
}

func (d *recordDialer) calls(addr string) int {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.n[addr]
}

func (d *recordDialer) total() int {
	d.mu.Lock()
	defer d.mu.Unlock()

	t := 0
	for _, v := range d.n {
		t += v
	}

	return t
}

func (d *recordDialer) server(i int) net.Conn {
	d.mu.Lock()
	defer d.mu.Unlock()

	return d.srv[i]
}

// eagerCfg is a mutable cluster Config for the eager-dial tests: the
// key is re-read live at every trigger point, so tests flip it while
// loops run. The redial timeout is short so persistence past it is
// observable.
type eagerCfg struct {
	testClusterCfg

	eager atomic.Bool
}

func (c *eagerCfg) GetEagerDial() bool { return c.eager.Load() }

func (*eagerCfg) GetRedialTimeout() time.Duration { return 50 * time.Millisecond }

func newEagerCluster(d Dialer, eager bool) (*Cluster, *eagerCfg) {
	cfg := &eagerCfg{}
	cfg.eager.Store(eager)

	return New(Deps{Dialer: d, ConnConfig: connCfgStub{}, Config: cfg}), cfg
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatal("timed out waiting for " + what)
		}

		time.Sleep(2 * time.Millisecond)
	}
}

// quiesce asserts n stops growing: a 300ms window (three max redial
// intervals) with no change.
func quiesce(t *testing.T, what string, n func() int) {
	t.Helper()

	deadline := time.Now().Add(5 * time.Second)

	for {
		before := n()

		time.Sleep(300 * time.Millisecond)

		if n() == before {
			return
		}

		if time.Now().After(deadline) {
			t.Fatal(what + " did not quiesce")
		}
	}
}

func TestEagerDialDefaultOff(t *testing.T) {
	d := newRecordDialer(false)
	c := New(Deps{Dialer: d, ConnConfig: connCfgStub{}, Config: testClusterCfg{freeze: time.Minute}})

	defer c.Apply(Topology{})

	c.Apply(Topology{Shards: []ShardTopology{{Masters: [][]string{{"eag-off-a:1"}}}}})
	time.Sleep(80 * time.Millisecond)

	if n := d.total(); n != 0 {
		t.Fatalf("eager off must not dial, got %d dials", n)
	}
}

func TestEagerDialOnApply(t *testing.T) {
	d := newRecordDialer(false)
	c, _ := newEagerCluster(d, true)

	defer c.Apply(Topology{})

	top := Topology{Shards: []ShardTopology{
		{Masters: [][]string{{"eag-on-a:1", "eag-on-b:1"}}, Replicas: [][]string{{"eag-on-r:1"}}},
		{Masters: [][]string{{"eag-on-c:1"}}},
	}}
	c.Apply(top)

	for _, a := range []string{"eag-on-a:1", "eag-on-b:1", "eag-on-r:1", "eag-on-c:1"} {
		waitFor(t, a+" dialed", func() bool { return d.calls(a) >= 1 })
	}

	// Idempotence: re-applying the same layout while the connections
	// are up must not dial again.
	before := d.total()

	c.Apply(top)
	time.Sleep(80 * time.Millisecond)

	if n := d.total(); n != before {
		t.Fatalf("re-apply dialed again: %d -> %d", before, n)
	}
}

func TestEagerDialRedialsAfterDrop(t *testing.T) {
	d := newRecordDialer(false)
	// GetPreDial is false (testClusterCfg): eager alone must start the
	// redial loop after an established connection drops.
	c, _ := newEagerCluster(d, true)

	defer c.Apply(Topology{})

	c.Apply(Topology{Shards: []ShardTopology{{Masters: [][]string{{"eag-drop-a:1"}}}}})
	waitFor(t, "first dial", func() bool { return d.calls("eag-drop-a:1") >= 1 })

	_ = d.server(0).Close() // peer vanishes: the conn reader fails

	waitFor(t, "redial after drop", func() bool { return d.calls("eag-drop-a:1") >= 2 })
}

func TestEagerDialPersistsPastRedialTimeout(t *testing.T) {
	d := newRecordDialer(true) // every dial refused
	c, cfg := newEagerCluster(d, true)

	defer c.Apply(Topology{})

	c.Apply(Topology{Shards: []ShardTopology{{Masters: [][]string{{"eag-per-a:1"}}}}})

	// The redial timeout is 50ms; the loop must still be attempting
	// long after it.
	time.Sleep(300 * time.Millisecond)

	before := d.calls("eag-per-a:1")
	waitFor(t, "attempts past the redial timeout", func() bool { return d.calls("eag-per-a:1") > before })

	// Turning the key off releases the loop at the (long past)
	// deadline.
	cfg.eager.Store(false)
	quiesce(t, "dials after eager off", func() int { return d.calls("eag-per-a:1") })
}

func TestEagerDialStopsOnRelease(t *testing.T) {
	d := newRecordDialer(true)
	c, _ := newEagerCluster(d, true)

	c.Apply(Topology{Shards: []ShardTopology{{Masters: [][]string{{"eag-rel-a:1"}}}}})
	waitFor(t, "dialing", func() bool { return d.calls("eag-rel-a:1") >= 1 })

	c.Apply(Topology{}) // refs drop to zero: sole terminator for eager
	quiesce(t, "dials after release", func() int { return d.calls("eag-rel-a:1") })
}

func TestEagerDialTopologyDiff(t *testing.T) {
	d := newRecordDialer(true)
	c, _ := newEagerCluster(d, true)

	defer c.Apply(Topology{})

	c.Apply(Topology{Shards: []ShardTopology{{Masters: [][]string{{"eag-diff-a:1"}}}}})
	waitFor(t, "server a dialing", func() bool { return d.calls("eag-diff-a:1") >= 1 })

	c.Apply(Topology{Shards: []ShardTopology{{Masters: [][]string{{"eag-diff-b:1"}}}}})
	waitFor(t, "server b dialing", func() bool { return d.calls("eag-diff-b:1") >= 1 })
	quiesce(t, "dials to the removed server", func() int { return d.calls("eag-diff-a:1") })
}
