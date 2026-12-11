package main

import "testing"

func TestParsePeers(t *testing.T) {
	members, err := parsePeers(" node-b=127.0.0.1:9002, node-c=127.0.0.1:9003 ", "node-a")
	if err != nil || len(members) != 2 || members["node-b"].Addr != "127.0.0.1:9002" || members["node-c"].Status != "alive" {
		t.Fatalf("unexpected peers: %v, %v", members, err)
	}
	empty, err := parsePeers("", "node-a")
	if err != nil || len(empty) != 0 {
		t.Fatalf("empty input: %v", err)
	}
}

func TestParsePeersRejectsInvalidInput(t *testing.T) {
	for _, input := range []string{
		"node-b", "=127.0.0.1:9002", "node-b=", "node-a=127.0.0.1:9002",
		"b=127.0.0.1:9002,b=127.0.0.1:9003",
		"b=127.0.0.1:9002,c=127.0.0.1:9002",
		"b=127.0.0.1:9002,", "b=127.0.0.1:0", "b=:9002",
		"b=0.0.0.0:9002", "b=127.0.0.1:70000", "b=127.0.0.1:-1",
	} {
		t.Run(input, func(t *testing.T) {
			if _, err := parsePeers(input, "node-a"); err == nil {
				t.Fatal("accepted invalid peer configuration")
			}
		})
	}
}
