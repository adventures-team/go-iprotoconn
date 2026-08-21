package cluster

import "math/rand/v2"

// Apply installs a topology as a reset/merge diff:
// servers of the new layout are acquired before the old layout is
// released, so endpoints present in both keep their reference count
// above zero and their connections open. Servers whose count drops to
// zero are shut down gracefully and forgotten. Each address group
// becomes one priority group, shuffled on creation.
func (c *Cluster) Apply(top Topology) {
	newShards := make([]*shard, len(top.Shards))
	for i, st := range top.Shards {
		sh := &shard{num: i + 1}
		sh.masters = c.buildGroups(st.Masters)
		sh.replicas = c.buildGroups(st.Replicas)
		newShards[i] = sh
	}

	replicas := false

	for _, st := range top.Shards {
		for _, g := range st.Replicas {
			if len(g) > 0 {
				replicas = true
			}
		}
	}

	c.mu.Lock()
	oldShards := c.shards
	c.shards = newShards
	c.mu.Unlock()
	c.hasReplicas.Store(replicas)

	if c.deps.Config != nil && c.deps.Config.GetEagerDial() {
		// Eager mode: every server referenced by the new layout gets
		// background connection maintenance; the kick never dials on
		// this goroutine (the initial Apply runs inside NewClient) and
		// no-ops on servers already connected or maintained.
		for _, sh := range newShards {
			kickGroups(sh.masters)
			kickGroups(sh.replicas)
		}
	}

	for _, sh := range oldShards {
		releaseGroups(sh.masters)
		releaseGroups(sh.replicas)
	}
}

func (c *Cluster) buildGroups(addrGroups [][]string) []*group {
	groups := make([]*group, 0, len(addrGroups))
	for _, addrs := range addrGroups {
		if len(addrs) == 0 {
			continue
		}

		g := &group{}

		for _, addr := range addrs {
			srv := acquire(addr, &c.deps)
			srv.addGroup(g)
			g.servers = append(g.servers, srv)
		}
		// Fisher–Yates shuffle to distribute load across client
		// processes.
		rand.Shuffle(len(g.servers), func(i, j int) {
			g.servers[i], g.servers[j] = g.servers[j], g.servers[i]
		})
		groups = append(groups, g)
	}

	return groups
}

func kickGroups(groups []*group) {
	for _, g := range groups {
		for _, srv := range g.snapshot() {
			srv.ensureConnected()
		}
	}
}

func releaseGroups(groups []*group) {
	for _, g := range groups {
		for _, srv := range g.snapshot() {
			srv.removeGroup(g)
			srv.release()
		}
	}
}
