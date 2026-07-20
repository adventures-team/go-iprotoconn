package cluster

import (
	"fmt"
	"time"
)

// Pick runs the two-pass server selection algorithm: the strict pass
// skips frozen servers, the relaxed pass allows them as a last resort.
// Collections are ordered by role preference with master fallback
// applied. shardNum is 1-based.
func (c *Cluster) Pick(shardNum int, from RolePref, exclude []*Server) (*Server, error) {
	c.mu.Lock()
	if shardNum < 1 || shardNum > len(c.shards) {
		n := len(c.shards)
		c.mu.Unlock()

		return nil, fmt.Errorf("%w: shard %d of %d", ErrNoServers, shardNum, n)
	}

	sh := c.shards[shardNum-1]
	c.mu.Unlock()

	freeze := c.freezeDuration()
	collections := c.collectionsFor(sh, from)

	for _, strict := range [2]bool{true, false} {
		for _, coll := range collections {
			if srv := scanCollection(coll, exclude, freeze, strict); srv != nil {
				return srv, nil
			}
		}
	}

	return nil, ErrNoServers
}

// collectionsFor orders the shard's collections by role preference,
// with master fallback applied.
func (c *Cluster) collectionsFor(sh *shard, from RolePref) [][]*group {
	switch from {
	case Replica:
		if c.masterFallback() {
			// Replica preference falls back to masters by default.
			return [][]*group{sh.replicas, sh.masters}
		}

		return [][]*group{sh.replicas}
	case MasterThenReplica:
		return [][]*group{sh.masters, sh.replicas}
	case ReplicaThenMaster:
		return [][]*group{sh.replicas, sh.masters}
	case Master:
		fallthrough
	default:
		return [][]*group{sh.masters}
	}
}

// scanCollection returns the first eligible server of the collection's
// priority groups, or nil.
func scanCollection(coll []*group, exclude []*Server, freeze time.Duration, strict bool) *Server {
	for _, g := range coll {
		for _, srv := range g.snapshot() {
			if contains(exclude, srv) {
				continue
			}

			if strict && srv.Frozen(freeze) {
				continue
			}

			if !srv.selectable() {
				continue
			}

			return srv
		}
	}

	return nil
}

func (c *Cluster) freezeDuration() time.Duration {
	if c.deps.Config != nil {
		return c.deps.Config.GetServerFreezeDuration()
	}

	return 0
}

func (c *Cluster) masterFallback() bool {
	if c.deps.Config != nil {
		return c.deps.Config.GetMasterFallback()
	}

	return true
}

func contains(list []*Server, s *Server) bool {
	for _, have := range list {
		if have == s {
			return true
		}
	}

	return false
}
