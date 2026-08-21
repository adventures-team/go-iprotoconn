// Package cluster implements the topology layer: shards with
// prioritized master/replica groups, a process-wide server registry
// deduplicated by address and reference-counted, demand dialing with
// background reconnection, error-driven freezing, and the two-pass
// selection algorithm with master fallback. Topologies apply as
// reset/merge diffs that preserve the connections of servers present
// in both the old and the new layout.
package cluster

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/adventures-team/go-iprotoconn/conn"
	"github.com/adventures-team/go-iprotoconn/ilog"
	"github.com/adventures-team/go-iprotoconn/metrics"
	"github.com/adventures-team/go-iprotoconn/wire"
)

// ErrNoServers reports that selection found no eligible server.
var ErrNoServers = errors.New("iproto: no servers available")

// RolePref is the server role preference for selection. Master — the
// zero value, and therefore the default — searches masters only;
// Replica searches replicas and, unless master fallback is disabled by
// configuration, falls back to masters; MasterThenReplica and
// ReplicaThenMaster search both collections in the given order.
type RolePref uint8

const (
	Master RolePref = iota
	Replica
	MasterThenReplica
	ReplicaThenMaster
)

// Dialer is satisfied by *net.Dialer.
type Dialer interface {
	DialContext(ctx context.Context, network, addr string) (net.Conn, error)
}

// Config is the cluster's layer-A configuration interface.
type Config interface {
	GetServerFreezeDuration() time.Duration
	GetMasterFallback() bool
	GetConnectionWaitTimeout() time.Duration
	GetFailOnCutoff() bool
	GetRedialInterval() time.Duration
	GetRedialBackoffMultiplier() float64
	GetMaxRedialInterval() time.Duration
	GetRedialTimeout() time.Duration
	GetRedialForever() bool
	GetPreDial() bool
	GetEagerDial() bool
}

// Deps is everything a cluster wires into its connections.
type Deps struct {
	Dialer     Dialer
	ConnConfig conn.Config
	Config     Config
	Metrics    metrics.Registry
	Logger     *slog.Logger
	Pool       wire.Pool
	Inbound    conn.Inbound // optional: peer-initiated dispatch (client.Handle)
}

func (d *Deps) fill() {
	if d.Dialer == nil {
		d.Dialer = &net.Dialer{}
	}

	if d.Metrics == nil {
		d.Metrics = metrics.Nop
	}

	if d.Logger == nil {
		d.Logger = ilog.DefaultThrottled()
	}

	if d.Pool == nil {
		d.Pool = wire.NewPool()
	}
}

// Topology is the parsed cluster layout: per shard, priority groups of
// server addresses (highest priority first).
type Topology struct {
	Shards []ShardTopology
}

// ShardTopology lists one shard's address groups.
type ShardTopology struct {
	Masters  [][]string
	Replicas [][]string
}

// Cluster routes messages to servers.
type Cluster struct {
	deps Deps

	hasReplicas atomic.Bool // any replica in the live topology

	mu     sync.Mutex
	shards []*shard
}

// New builds an empty cluster; call Apply to install a topology.
func New(deps Deps) *Cluster {
	deps.fill()
	return &Cluster{deps: deps}
}

// HasReplicas reports whether the live topology declares any replica,
// cluster-wide; re-evaluated on every Apply. The dispatch layer
// consults it for the freeze decision on established-connection
// losses.
func (c *Cluster) HasReplicas() bool { return c.hasReplicas.Load() }

// ServerSnapshot is one row of [Cluster.Snapshot]: a server's
// instantaneous, side-effect-free view.
type ServerSnapshot struct {
	Addr   string
	Shard  int       // 1-based
	Role   RolePref  // Master or Replica: the collection membership
	State  ConnState // never triggers a dial
	Frozen bool      // inside the freeze window
}

// Snapshot reports every server of the live topology, in selection
// order, without side effects (no dials). Rows are individually
// consistent but not synchronized with each other.
func (c *Cluster) Snapshot() []ServerSnapshot {
	freeze := c.deps.Config.GetServerFreezeDuration()

	c.mu.Lock()
	shards := c.shards
	c.mu.Unlock()

	var out []ServerSnapshot

	for _, sh := range shards {
		out = appendSnapshots(out, sh.num, Master, sh.masters, freeze)
		out = appendSnapshots(out, sh.num, Replica, sh.replicas, freeze)
	}

	return out
}

func appendSnapshots(out []ServerSnapshot, shard int, role RolePref, groups []*group, freeze time.Duration) []ServerSnapshot {
	for _, g := range groups {
		for _, s := range g.snapshot() {
			out = append(out, ServerSnapshot{
				Addr:   s.Addr(),
				Shard:  shard,
				Role:   role,
				State:  s.connState(),
				Frozen: s.Frozen(freeze),
			})
		}
	}

	return out
}

// ShardCount returns the number of configured shards.
func (c *Cluster) ShardCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()

	return len(c.shards)
}

// Close releases every server reference (gracefully shutting down
// connections whose refcount drops to zero).
func (c *Cluster) Close(ctx context.Context) {
	c.Apply(Topology{})

	_ = ctx
}

type shard struct {
	num      int
	masters  []*group
	replicas []*group
}

// group is one priority group; servers move to its tail on error.
type group struct {
	mu      sync.Mutex
	servers []*Server
}

func (g *group) snapshot() []*Server {
	g.mu.Lock()
	defer g.mu.Unlock()

	out := make([]*Server, len(g.servers))
	copy(out, g.servers)

	return out
}

func (g *group) moveToTail(s *Server) {
	g.mu.Lock()
	defer g.mu.Unlock()

	for i, srv := range g.servers {
		if srv == s {
			copy(g.servers[i:], g.servers[i+1:])
			g.servers[len(g.servers)-1] = s

			return
		}
	}
}
