package main

import (
	"fmt"
	"net"
	"strings"
	"swim/internal/swim"
)

func parsePeers(input, selfID string) (map[string]swim.Member, error) {
	members := make(map[string]swim.Member)
	if strings.TrimSpace(input) == "" {
		return members, nil
	}
	addresses := make(map[string]bool)
	for _, entry := range strings.Split(input, ",") {
		id, address, found := strings.Cut(strings.TrimSpace(entry), "=")
		id, address = strings.TrimSpace(id), strings.TrimSpace(address)
		if !found || id == "" || address == "" {
			return nil, fmt.Errorf("invalid peer %q; use id=host:port", entry)
		}
		if id == selfID {
			return nil, fmt.Errorf("peer ID %q equals the local ID", id)
		}
		if _, exists := members[id]; exists {
			return nil, fmt.Errorf("duplicate peer ID %q", id)
		}
		resolved, err := resolveAddress(address)
		if err != nil {
			return nil, fmt.Errorf("peer %s: %w", id, err)
		}
		if addresses[resolved] {
			return nil, fmt.Errorf("duplicate peer address %s", resolved)
		}
		addresses[resolved] = true
		members[id] = swim.Member{ID: id, Addr: resolved, Status: swim.Alive}
	}
	return members, nil
}

func resolveAddress(address string) (string, error) {
	addr, err := net.ResolveUDPAddr("udp4", address)
	if err != nil {
		return "", fmt.Errorf("invalid UDP address %q: %w", address, err)
	}
	if addr.Port == 0 || addr.IP == nil || addr.IP.IsUnspecified() {
		return "", fmt.Errorf("use a concrete IPv4 host and nonzero port: %q", address)
	}
	return addr.String(), nil
}
