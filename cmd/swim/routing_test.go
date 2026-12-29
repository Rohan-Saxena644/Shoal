package main

import (
	"net"
	"swim/internal/swim"
	"testing"
	"time"
)

func TestRoutingFollowsTimeoutAndGossip(t *testing.T) {
	a := swim.Member{ID: "a", Addr: "127.0.0.1:9001", Status: swim.Alive}
	b := swim.Member{ID: "b", Addr: "127.0.0.1:9002", Status: swim.Alive}
	node := swim.Node{Info: a, Members: map[string]swim.Member{"a": a, "b": b}}
	cfg := swim.DefaultConfig()
	p, err := swim.NewProtocol(&node, cfg, func(swim.Message, net.Addr) error { return nil }, nil)
	if err != nil {
		t.Fatal(err)
	}
	table := newRouting(node.Members, 128, t.Logf)
	p.OnStatusChange = table.update
	now := time.Unix(0, 0)
	p.Tick(now)
	now = now.Add(cfg.ProbeInterval)
	p.Tick(now)
	now = now.Add(cfg.DirectTimeout)
	p.Tick(now)
	key := "b#0"
	check := func(want string) {
		t.Helper()
		if got, _ := table.ring.Lookup(key); got != want {
			t.Fatalf("got %q, want %q", got, want)
		}
	}
	check("b")
	now = now.Add(cfg.SuspectTimeout)
	p.Tick(now)
	check("a")
	addr, err := net.ResolveUDPAddr("udp4", b.Addr)
	if err != nil {
		t.Fatal(err)
	}
	gossip := func(update swim.Member) {
		msg := swim.Message{Type: "ping", From: "b", Seq: 1, Updates: []swim.Member{update}}
		p.Handle(swim.ReceivedMessage{Message: msg, Sender: addr}, now)
	}
	gossip(b)
	check("a")
	b.Incarnation++
	gossip(b)
	check("b")
	b.Status = swim.Dead
	gossip(b)
	check("a")
}
