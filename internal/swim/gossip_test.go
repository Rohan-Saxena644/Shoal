package swim

import (
	"encoding/json"
	"fmt"
	"net"
	"testing"
	"time"
)

func TestMembershipUpdateOrdering(t *testing.T) {
	for _, tc := range []struct {
		name                   string
		oldStatus, newStatus   string
		oldVersion, newVersion uint64
		accept                 bool
	}{
		{"suspect beats alive", Alive, Suspect, 2, 2, true},
		{"dead beats suspect", Suspect, Dead, 2, 2, true},
		{"same version alive cannot refute", Suspect, Alive, 2, 2, false},
		{"same version suspect cannot revive", Dead, Suspect, 2, 2, false},
		{"old death ignored", Alive, Dead, 3, 2, false},
		{"new alive refutes", Suspect, Alive, 2, 3, true},
		{"new alive revives", Dead, Alive, 2, 3, true},
		{"new suspicion supersedes old death", Dead, Suspect, 2, 3, true},
		{"duplicate ignored", Suspect, Suspect, 2, 2, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestCluster(t, "a", "b")
			p := c.protocols["a"]
			old := c.nodes["a"].Members["b"]
			old.Status, old.Incarnation = tc.oldStatus, tc.oldVersion
			c.nodes["a"].Members["b"] = old
			update := old
			update.Status, update.Incarnation = tc.newStatus, tc.newVersion
			p.mergeUpdate(update, c.now)
			want := old
			if tc.accept {
				want = update
			}
			if got := c.nodes["a"].Members["b"]; got != want {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}

func TestDuplicateSuspicionDoesNotExtendDeadline(t *testing.T) {
	c := newTestCluster(t, "a", "b")
	p := c.protocols["a"]
	update := c.nodes["a"].Members["b"]
	update.Status = Suspect
	p.mergeUpdate(update, c.now)
	deadline := p.suspicions["b"]
	p.mergeUpdate(update, c.now.Add(500*time.Millisecond))
	if p.suspicions["b"] != deadline {
		t.Fatal("duplicate extended deadline")
	}
	p.Tick(deadline)
	if c.nodes["a"].Members["b"].Status != Dead || p.gossip["b"].member.Status != Dead {
		t.Fatal("expired suspicion was not disseminated as dead")
	}
}

func TestPiggybackRefutationRoundTrip(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	a := c.protocols["a"]
	accusation := c.nodes["a"].Members["b"]
	accusation.Status = Suspect
	a.mergeUpdate(accusation, c.now)
	// Only a initially suspects b. The ping tells b; its ack carries alive/1.
	a.startProbe("b", c.now)
	c.deliver(t, nil)
	if a.pending != nil || len(a.suspicions) != 0 {
		t.Fatal("probe/refutation did not finish")
	}
	for _, id := range []string{"a", "b"} {
		member := c.nodes[id].Members["b"]
		if member.Status != Alive || member.Incarnation != 1 {
			t.Fatalf("%s: %+v", id, member)
		}
	}
	a.startProbe("c", c.now)
	c.deliver(t, nil)
	if c.nodes["c"].Members["b"].Incarnation != 1 {
		t.Fatal("refutation did not reach third node")
	}
	a.mergeUpdate(accusation, c.now)
	if c.nodes["a"].Members["b"].Status != Alive {
		t.Fatal("old suspicion overrode recovery")
	}
}

func TestSelfRefutesAccusationsAndUpdatesBothCopies(t *testing.T) {
	for _, status := range []string{Suspect, Dead} {
		c := newTestCluster(t, "a", "b")
		p := c.protocols["a"]
		update := p.node.Info
		update.Status, update.Incarnation = status, 7
		p.mergeUpdate(update, c.now)
		if p.node.Info.Status != Alive || p.node.Info.Incarnation != 8 || p.node.Info != p.node.Members["a"] {
			t.Fatal("self refutation did not update identity and membership")
		}
		p.mergeUpdate(update, c.now)
		if p.node.Info.Incarnation != 8 {
			t.Fatal("stale accusation bumped incarnation again")
		}
	}
}

func TestGossipCannotBypassSourceOrMembershipValidation(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	p := c.protocols["a"]
	old := p.node.Members["c"]
	dead := old
	dead.Status = Dead
	msg := Message{Type: "ping", From: "b", Seq: 1, Updates: []Member{dead}}
	c.incoming("a", "c", msg, c.now) // Claimed b, actual c.
	if p.node.Members["c"] != old {
		t.Fatal("wrong source injected gossip")
	}
	msg.Type = "unknown"
	c.incoming("a", "b", msg, c.now)
	if p.node.Members["c"] != old {
		t.Fatal("unknown message injected gossip")
	}
	msg.Type = "ping"
	msg.Updates = make([]Member, maxPiggybackUpdates+1)
	msg.Updates[0] = dead
	c.incoming("a", "b", msg, c.now)
	if p.node.Members["c"] != old {
		t.Fatal("oversized update batch injected gossip")
	}
	for _, update := range []Member{
		{ID: "x", Addr: old.Addr, Status: Alive},
		{ID: "c", Addr: "127.0.0.1:9999", Status: Dead},
		{ID: "c", Addr: old.Addr, Status: "invalid"},
	} {
		p.mergeUpdate(update, c.now)
	}
	if len(p.node.Members) != 3 || p.node.Members["c"] != old {
		t.Fatal("accepted invalid member")
	}
}

func TestNewIncarnationIsNotSuspectedByOldProbe(t *testing.T) {
	c := newTestCluster(t, "a", "b")
	p := c.protocols["a"]
	p.startProbe("b", c.now)
	update := p.node.Members["b"]
	update.Incarnation = 1
	p.mergeUpdate(update, c.now.Add(50*time.Millisecond))
	p.Tick(c.now.Add(p.config.DirectTimeout))
	if p.node.Members["b"].Status != Alive || p.pending != nil {
		t.Fatal("old outstanding probe suspected a newer incarnation")
	}
}

func TestPiggybackBudgetRetransmissionAndReplacement(t *testing.T) {
	var names []string
	for i := 0; i < 30; i++ {
		names = append(names, fmt.Sprintf("node-%02d", i))
	}
	c := newTestCluster(t, names...)
	p := c.protocols[names[0]]
	for _, member := range p.node.Members {
		p.queueUpdate(member)
	}
	p.emit("ping", "", 1, names[1])
	first := c.packets[0].message
	data, err := json.Marshal(first)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Updates) > maxPiggybackUpdates || len(data) > maxGossipPacketBytes {
		t.Fatal("piggyback exceeded packet budget")
	}
	if len(first.Updates) < 2 || first.Updates[1].ID != names[1] {
		t.Fatal("destination not prioritized")
	}
	old := p.gossip[names[1]].member
	newer := old
	newer.Incarnation++
	p.queueUpdate(newer)
	if p.gossip[names[1]].sent != 0 || p.gossip[names[1]].member != newer {
		t.Fatal("replacement retained old version/budget")
	}
	// A failed send must not consume the retransmission budget.
	send := p.send
	p.send = func(Message, net.Addr) error { return fmt.Errorf("injected send failure") }
	p.emit("ping", "", 2, names[1])
	if p.gossip[names[1]].sent != 0 {
		t.Fatal("failed send consumed budget")
	}
	p.send = send
	seen := make(map[string]bool)
	for i := 0; i < 200; i++ {
		p.emit("ping", "", uint64(i+3), names[1])
		for _, update := range c.packets[len(c.packets)-1].message.Updates {
			seen[update.ID] = true
		}
	}
	if len(p.gossip) != 0 || len(seen) != len(names) {
		t.Fatal("queue did not drain fairly")
	}
	if first.Updates[1] != old {
		t.Fatal("later replacement mutated an in-flight packet")
	}
}

func TestDeathGossipConvergesWithPacketLoss(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c", "d", "e")
	// Only a detects e. Others must learn through protocol packets, not probes of e.
	c.protocols["a"].setStatus("e", Dead)
	deliveries := 0
	for round := 0; round < 20; round++ {
		for _, pair := range [][2]string{{"a", "b"}, {"b", "c"}, {"c", "d"}, {"d", "a"}} {
			c.protocols[pair[0]].emit("ping", "", uint64(round+1), pair[1])
			c.deliver(t, func(packet testPacket) bool {
				deliveries++
				return deliveries%5 == 0
			})
		}
	}
	for _, id := range []string{"a", "b", "c", "d"} {
		if c.nodes[id].Members["e"].Status != Dead {
			t.Fatalf("%s did not learn death", id)
		}
	}
}
