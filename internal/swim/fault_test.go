package swim

import (
	"testing"
	"time"
)

func TestDelayedAckAfterIndirectRescue(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c", "d")
	a := c.protocols["a"]
	a.startProbe("b", c.now)
	var delayed testPacket
	c.deliver(t, func(p testPacket) bool {
		if p.message.Type == "ack" && p.to == "a" {
			delayed = p
			return true
		}
		return false
	})
	c.now = c.now.Add(a.config.DirectTimeout)
	a.Tick(c.now)
	lost := 0
	c.deliver(t, func(p testPacket) bool {
		if p.message.Type == "ping-req" && p.to == "c" {
			lost++
			return true
		}
		return false
	})
	if delayed.from != "b" || lost != 1 || a.pending != nil || a.node.Members["b"].Status != Alive {
		t.Fatal("remaining helper did not rescue the probe after packet loss")
	}

	a.startProbe("b", c.now)
	c.now = c.now.Add(50 * time.Millisecond)
	c.incoming(delayed.to, delayed.from, delayed.message, c.now)
	if a.pending == nil {
		t.Fatal("delayed reply completed the next probe")
	}
	c.deliver(t, nil)
	if a.pending != nil {
		t.Fatal("fresh reply failed to complete the next probe")
	}
}

func split(p testPacket) bool {
	return (p.from == "a" || p.from == "b") != (p.to == "a" || p.to == "b")
}

func TestShortPartitionRecovery(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c", "d")
	a := c.protocols["a"]
	a.startProbe("c", c.now)
	c.deliver(t, split)
	for _, delay := range []time.Duration{a.config.DirectTimeout, a.config.IndirectTimeout} {
		c.now = c.now.Add(delay)
		a.Tick(c.now)
		c.deliver(t, split)
	}
	a.startProbe("b", c.now)
	c.deliver(t, split)
	for _, id := range []string{"a", "b"} {
		if c.nodes[id].Members["c"].Status != Suspect {
			t.Fatalf("%s did not learn suspicion across the local link", id)
		}
	}

	// Restore connectivity before the suspicion deadline. C learns via B's ack.
	c.now = c.now.Add(a.config.SuspectTimeout / 2)
	for _, peer := range []string{"b", "a", "d", "b"} {
		c.protocols["c"].startProbe(peer, c.now)
		c.deliver(t, nil)
	}
	c.now = c.now.Add(a.config.SuspectTimeout)
	for id, p := range c.protocols {
		p.Tick(c.now)
		got := p.node.Members["c"]
		if got.Status != Alive || got.Incarnation != 1 || len(p.suspicions) != 0 {
			t.Fatalf("%s failed to recover after healing: %+v", id, got)
		}
	}
}

func TestLongPartition(t *testing.T) {
	ids := []string{"a", "b", "c", "d"}
	c := newTestCluster(t, ids...)
	for step := 0; step < 1200; step++ {
		for _, id := range ids {
			c.protocols[id].Tick(c.now)
		}
		c.deliver(t, split)
		c.now = c.now.Add(25 * time.Millisecond)
	}
	for id, node := range c.nodes {
		for peer, m := range node.Members {
			want := Alive
			if split(testPacket{from: id, to: peer}) {
				want = Dead
			}
			if m.Status != want {
				t.Errorf("%s sees %s as %s, want %s", id, peer, m.Status, want)
			}
		}
	}
}
