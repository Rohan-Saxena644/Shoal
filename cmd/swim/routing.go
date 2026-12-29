package main

import (
	"sort"
	"strconv"
	"swim/internal/ring"
	"swim/internal/swim"
)

func (r *routingTable) show(members map[string]swim.Member) {
	counts := make(map[string]int)
	for _, id := range r.owners {
		counts[id]++
	}
	ids := make([]string, 0, len(members))
	for id := range members {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	r.logf("%-16s %-8s %12s %12s", "member", "status", "incarnation", "sample keys")
	for _, id := range ids {
		m := members[id]
		r.logf("%-16s %-8s %12d %12d", id, m.Status, m.Incarnation, counts[id])
	}
}

type routingTable struct {
	ring   *ring.Ring
	owners []string
	logf   func(string, ...any)
}

func newRouting(members map[string]swim.Member, vnodes int, logf func(string, ...any)) *routingTable {
	var ids []string
	for id, member := range members {
		if member.Status != swim.Dead {
			ids = append(ids, id)
		}
	}
	table := &routingTable{ring.New(vnodes, ids...), make([]string, 1000), logf}
	table.measure()
	logf("ring ready: %d members, %d virtual nodes each", len(ids), vnodes)
	return table
}

func (r *routingTable) measure() int {
	moved := 0
	for i, old := range r.owners {
		owner, _ := r.ring.Lookup(strconv.Itoa(i))
		if owner != old {
			moved++
		}
		r.owners[i] = owner
	}
	return moved
}

func (r *routingTable) update(member swim.Member) {
	var changed bool
	switch member.Status {
	case swim.Dead:
		changed = r.ring.Remove(member.ID)
	case swim.Alive:
		changed = r.ring.Add(member.ID)
	}
	if changed {
		moved := r.measure()
		r.logf("ring: %s %s, %d/%d sample keys moved (%.1f%%)", member.ID, member.Status, moved, len(r.owners), 100*float64(moved)/float64(len(r.owners)))
	}
}
