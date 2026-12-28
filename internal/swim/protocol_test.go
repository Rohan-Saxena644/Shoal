package swim

import (
	"fmt"
	"math/rand"
	"net"
	"testing"
	"time"
)

type testPacket struct {
	from    string
	to      string
	message Message
}

type testCluster struct {
	now       time.Time
	nodes     map[string]*Node
	protocols map[string]*Protocol
	packets   []testPacket
}

func newTestCluster(t *testing.T, names ...string) *testCluster {
	t.Helper()
	c := &testCluster{now: time.Unix(1000, 0), nodes: make(map[string]*Node), protocols: make(map[string]*Protocol)}
	addresses := make(map[string]string)
	for i, name := range names {
		addresses[name] = fmt.Sprintf("127.0.0.1:%d", 9001+i)
	}
	for _, name := range names {
		node := &Node{Members: make(map[string]Member)}
		for id, address := range addresses {
			node.Members[id] = Member{ID: id, Addr: address, Status: Alive}
		}
		node.Info = node.Members[name]
		config := Config{ProbeInterval: 2 * time.Second, DirectTimeout: 100 * time.Millisecond, IndirectTimeout: 200 * time.Millisecond, SuspectTimeout: time.Second, Helpers: 3}
		send := func(msg Message, addr net.Addr) error {
			if addr == nil {
				t.Fatal("nil destination")
			}
			for id, address := range addresses {
				if addr.String() == address {
					c.packets = append(c.packets, testPacket{from: name, to: id, message: msg})
					return nil
				}
			}
			return fmt.Errorf("unknown destination %s", addr)
		}
		p, err := NewProtocol(node, config, send, nil)
		if err != nil {
			t.Fatal(err)
		}
		p.random = rand.New(rand.NewSource(1))
		c.nodes[name], c.protocols[name] = node, p
	}
	return c
}

func (c *testCluster) incoming(to, from string, msg Message, now time.Time) {
	c.protocols[to].Handle(ReceivedMessage{Message: msg, Sender: c.protocols[to].addresses[from]}, now)
}

func (c *testCluster) deliver(t *testing.T, drop func(testPacket) bool) {
	t.Helper()
	for steps := 0; len(c.packets) > 0; steps++ {
		if steps > 1000 {
			t.Fatal("message loop did not settle")
		}
		packet := c.packets[0]
		c.packets = c.packets[1:]
		if drop == nil || !drop(packet) {
			c.incoming(packet.to, packet.from, packet.message, c.now)
		}
	}
}

func TestDirectProbeAndAckValidation(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	p := c.protocols["a"]
	p.startProbe("b", c.now)
	for _, msg := range []Message{
		{Type: "ack", From: "b", Seq: 101},
		{Type: "ack", From: "b", Seq: 0},
		{Type: "ack", From: "c", Seq: 1},
		{Type: "indirect-ack", From: "c", Target: "b", Seq: 1},
	} {
		c.incoming("a", msg.From, msg, c.now)
		if p.pending == nil {
			t.Fatalf("accepted invalid acknowledgement %+v", msg)
		}
	}
	// Correct identity with the wrong source address is also rejected.
	c.incoming("a", "c", Message{Type: "ack", From: "b", Seq: 1}, c.now)
	if p.pending == nil {
		t.Fatal("accepted wrong source")
	}
	c.deliver(t, nil)
	if p.pending != nil || c.nodes["a"].Members["b"].Status != Alive {
		t.Fatal("matching direct acknowledgement failed")
	}
	// A duplicate must not complete the next probe.
	p.startProbe("b", c.now)
	c.incoming("a", "b", Message{Type: "ack", From: "b", Seq: 1}, c.now)
	if p.pending == nil || p.pending.seq != 2 {
		t.Fatal("stale acknowledgement completed a newer probe")
	}
}

func TestIndirectProbeRescuesLostDirectPath(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	a := c.protocols["a"]
	a.startProbe("b", c.now)
	c.deliver(t, func(p testPacket) bool { return p.from == "a" && p.to == "b" })
	c.now = c.now.Add(a.config.DirectTimeout)
	a.Tick(c.now)
	if a.pending == nil || !a.pending.indirect || !a.pending.helpers["c"] {
		t.Fatal("direct timeout did not ask c to help")
	}
	// A result from the target pretending to be a helper must not count.
	c.incoming("a", "b", Message{Type: "indirect-ack", From: "b", Target: "b", Seq: 1}, c.now)
	if a.pending == nil {
		t.Fatal("accepted an unselected helper")
	}
	c.deliver(t, nil)
	if a.pending != nil || c.nodes["a"].Members["b"].Status != Alive {
		t.Fatal("helper did not rescue the probe")
	}
	if len(c.protocols["c"].relays) != 0 {
		t.Fatal("completed relay was not removed")
	}
}

func TestHelperKeepsOwnProbeSeparate(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	helper := c.protocols["c"]
	helper.startProbe("b", c.now)
	request := Message{Type: "ping-req", From: "a", Target: "b", Seq: 1}
	c.incoming("c", "a", request, c.now)
	c.incoming("c", "a", request, c.now) // Duplicate request.
	if len(helper.relays) != 1 || helper.pending.seq != 1 || helper.seq != 2 {
		t.Fatal("relay collided with own probe or duplicate allocated another relay")
	}
	c.packets = nil
	c.incoming("c", "b", Message{Type: "ack", From: "b", Seq: 2}, c.now)
	if helper.pending == nil || len(helper.relays) != 0 || len(c.packets) != 1 {
		t.Fatal("relay acknowledgement changed own outstanding probe")
	}
	forward := c.packets[0]
	if forward.to != "a" || forward.message.Type != "indirect-ack" || forward.message.Seq != 1 || forward.message.Target != "b" {
		t.Fatalf("incorrect forwarded acknowledgement: %+v", forward)
	}
}

func TestFailedProbeSuspectThenDeadWithoutDeadlineExtension(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	a := c.protocols["a"]
	a.startProbe("b", c.now)
	a.Tick(c.now.Add(100 * time.Millisecond))
	a.Tick(c.now.Add(300 * time.Millisecond))
	if c.nodes["a"].Members["b"].Status != Suspect {
		t.Fatal("indirect failure should first suspect b")
	}
	deadline := a.suspicions["b"]
	a.startProbe("b", c.now.Add(400*time.Millisecond))
	a.Tick(c.now.Add(500 * time.Millisecond))
	a.Tick(c.now.Add(700 * time.Millisecond))
	if a.suspicions["b"] != deadline {
		t.Fatal("repeated failure extended suspicion")
	}
	a.Tick(deadline.Add(-time.Nanosecond))
	if c.nodes["a"].Members["b"].Status != Suspect {
		t.Fatal("declared dead too early")
	}
	a.Tick(deadline)
	if c.nodes["a"].Members["b"].Status != Dead {
		t.Fatal("suspicion did not expire")
	}
	c.incoming("a", "b", Message{Type: "ack", From: "b", Seq: 2}, deadline)
	if c.nodes["a"].Members["b"].Status != Dead {
		t.Fatal("late acknowledgement revived dead node")
	}
}

func TestAckAloneCannotClearSuspicion(t *testing.T) {
	c := newTestCluster(t, "a", "b")
	a := c.protocols["a"]
	a.startProbe("b", c.now)
	a.Tick(c.now.Add(100 * time.Millisecond)) // No helper available.
	if c.nodes["a"].Members["b"].Status != Suspect {
		t.Fatal("expected suspicion without helpers")
	}
	a.startProbe("b", c.now.Add(200*time.Millisecond))
	c.incoming("a", "b", Message{Type: "ack", From: "b", Seq: 2}, c.now.Add(210*time.Millisecond))
	if a.pending != nil || c.nodes["a"].Members["b"].Status != Suspect || len(a.suspicions) != 1 {
		t.Fatal("ack without a newer alive update erased suspicion")
	}
}

func TestLateAckCannotBeatUnprocessedTimeout(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	a := c.protocols["a"]
	a.startProbe("b", c.now)
	// No Tick runs before this delayed acknowledgement. Handle must still expire it.
	c.incoming("a", "b", Message{Type: "ack", From: "b", Seq: 1}, c.now.Add(301*time.Millisecond))
	if a.pending != nil || c.nodes["a"].Members["b"].Status != Suspect {
		t.Fatal("late acknowledgement won against an unprocessed deadline")
	}
}

func TestRelayExpiresAndRejectsLateAck(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c")
	helper := c.protocols["c"]
	c.incoming("c", "a", Message{Type: "ping-req", From: "a", Target: "b", Seq: 42}, c.now)
	c.packets = nil
	c.incoming("c", "b", Message{Type: "ack", From: "b", Seq: 1}, c.now.Add(201*time.Millisecond))
	if len(helper.relays) != 0 || len(c.packets) != 0 {
		t.Fatal("expired relay forwarded a late acknowledgement")
	}
}

func TestPeriodicProbesAndHelperSelection(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c", "d", "e")
	a := c.protocols["a"]
	a.config.Helpers = 2
	a.Tick(c.now)
	a.Tick(c.now.Add(2 * time.Second))
	if a.pending == nil {
		t.Fatal("scheduled tick did not start a probe")
	}
	seq, target := a.pending.seq, a.pending.target
	a.Tick(c.now.Add(2050 * time.Millisecond))
	if a.pending.seq != seq {
		t.Fatal("overwrote an outstanding probe")
	}
	a.Tick(c.now.Add(2100 * time.Millisecond))
	if len(a.pending.helpers) != 2 || a.pending.helpers["a"] || a.pending.helpers[target] {
		t.Fatal("wrong helper count or selected self/target")
	}
	c.incoming("a", target, Message{Type: "ack", From: target, Seq: seq}, c.now.Add(2150*time.Millisecond))
	a.Tick(c.now.Add(4 * time.Second))
	if a.pending == nil || a.pending.seq <= seq {
		t.Fatal("periodic probes did not continue")
	}
	if a.pending.indirect {
		t.Fatal("new probe inherited the previous probe's indirect phase")
	}
}

func TestNoPeersAndDeadPeersAreNotProbed(t *testing.T) {
	c := newTestCluster(t, "a", "b")
	a := c.protocols["a"]
	a.setStatus("b", Dead)
	a.Tick(c.now)
	a.Tick(c.now.Add(10 * time.Second))
	if len(c.packets) != 0 || a.pending != nil {
		t.Fatal("probed dead peer or self")
	}
	c = newTestCluster(t, "a")
	c.protocols["a"].Tick(c.now)
	c.protocols["a"].Tick(c.now.Add(10 * time.Second))
	if len(c.packets) != 0 {
		t.Fatal("standalone node sent a probe")
	}
}

func TestTenNodesDetectCrashWithoutFalseDeaths(t *testing.T) {
	c := newTestCluster(t, "a", "b", "c", "d", "e", "f", "g", "h", "i", "j")
	start := c.now
	for step := 0; step <= 2000; step++ {
		c.now = start.Add(time.Duration(step) * 25 * time.Millisecond)
		for _, id := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"} {
			c.protocols[id].Tick(c.now)
		}
		// Node j has crashed: it neither advances its clock nor receives packets.
		c.deliver(t, func(packet testPacket) bool { return packet.from == "j" || packet.to == "j" })
	}
	for id, node := range c.nodes {
		if id == "j" {
			continue
		}
		for peer, member := range node.Members {
			want := Alive
			if peer == "j" {
				want = Dead
			}
			if member.Status != want {
				t.Errorf("%s sees %s as %s, want %s", id, peer, member.Status, want)
			}
		}
	}
}
