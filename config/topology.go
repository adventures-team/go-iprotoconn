package config

import (
	"context"
	"errors"
	"fmt"
	"reflect"

	"github.com/adventures-team/go-iprotoconn/cluster"
	"github.com/adventures-team/go-iprotoconn/internal/safe"
)

// ErrNoTopology reports a Source with no server topology configured.
var ErrNoTopology = errors.New("iproto: no topology configured")

// Topology roots: the sharded layout plus the
// single-shard shorthand paths.
const (
	pathShards   = "/shards"
	pathMasters  = "/masters"
	pathReplicas = "/replicas"
)

// TopologyProvider parses and watches the cluster layout.
type TopologyProvider interface {
	// Topology parses the current state.
	Topology() (cluster.Topology, error)
	// Watch emits a full topology on every relevant configuration
	// change. It returns nil when the Source is not Subscribable —
	// hot reconnect is then omitted and the caller must warn that a
	// restart is needed to pick up new server endpoints.
	Watch(ctx context.Context) <-chan cluster.Topology
}

// NewTopologyProvider reads the topology paths:
// /shards/<n>/masters, /shards/<n>/replicas with numbered lower-priority
// groups at /masters/2, /3, …, and the single-shard shorthand /masters,
// /replicas. Every list is read with GetStrings (comma-separated scalar
// or JSON/YAML array).
func NewTopologyProvider(src Source) TopologyProvider {
	return &topologyProvider{src: src}
}

type topologyProvider struct{ src Source }

// groupsAt reads the priority groups rooted at base: the base path
// itself is group 1; lower-priority groups live at /2, /3, … probed
// until the first empty result.
func (t *topologyProvider) groupsAt(base string) [][]string {
	var groups [][]string

	first := t.src.GetStrings(base, nil)
	if len(first) == 0 {
		return nil
	}

	groups = append(groups, first)

	for i := 2; ; i++ {
		g := t.src.GetStrings(fmt.Sprintf("%s/%d", base, i), nil)
		if len(g) == 0 {
			return groups
		}

		groups = append(groups, g)
	}
}

func (t *topologyProvider) Topology() (cluster.Topology, error) {
	var top cluster.Topology

	for n := 1; ; n++ {
		st := cluster.ShardTopology{
			Masters:  t.groupsAt(fmt.Sprintf("%s/%d%s", pathShards, n, pathMasters)),
			Replicas: t.groupsAt(fmt.Sprintf("%s/%d%s", pathShards, n, pathReplicas)),
		}
		if len(st.Masters) == 0 && len(st.Replicas) == 0 {
			break
		}

		top.Shards = append(top.Shards, st)
	}

	if len(top.Shards) == 0 {
		// Single-shard shorthand (shard_num 0 semantics).
		st := cluster.ShardTopology{
			Masters:  t.groupsAt(pathMasters),
			Replicas: t.groupsAt(pathReplicas),
		}
		if len(st.Masters) > 0 || len(st.Replicas) > 0 {
			top.Shards = append(top.Shards, st)
		}
	}

	if len(top.Shards) == 0 {
		return top, ErrNoTopology
	}

	return top, nil
}

func (t *topologyProvider) Watch(ctx context.Context) <-chan cluster.Topology {
	sub, ok := t.src.(Subscribable)
	if !ok {
		return nil
	}

	notify := make(chan struct{}, 1)
	for _, path := range []string{pathShards, pathMasters, pathReplicas} {
		if err := sub.SubscribeChanSubtree(path, notify); err != nil {
			return nil
		}
	}

	out := make(chan cluster.Topology)

	go func() {
		defer close(out)
		defer func() {
			for _, path := range []string{pathShards, pathMasters, pathReplicas} {
				sub.UnsubscribeChanSubtree(path, notify)
			}
		}()
		// Start from an empty baseline: the first notification always
		// emits, so a change racing the caller's initial Topology()
		// read is never lost (Apply is idempotent).
		var last cluster.Topology

		for {
			select {
			case <-ctx.Done():
				return
			case <-notify:
			}

			var (
				top  cluster.Topology
				terr error
			)
			// A panicking Source costs this iteration, not the watcher.

			if !safe.Call(nil, "topology parse", func() { top, terr = t.Topology() }) {
				continue
			}

			if terr != nil || reflect.DeepEqual(top, last) {
				continue
			}

			last = top
			select {
			case out <- top:
			case <-ctx.Done():
				return
			}
		}
	}()

	return out
}
