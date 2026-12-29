package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"os"
	"os/signal"
	"strings"
	"swim/internal/swim"
	"syscall"
	"time"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	id := flag.String("id", "node-a", "Unique ID for this node")
	addr := flag.String("addr", "127.0.0.1:9001", "UDP address for this node")
	peers := flag.String("peers", "", "Known peers: node-b=127.0.0.1:9002,node-c=127.0.0.1:9003")
	peer := flag.String("peer", "", "Single peer address (legacy flag)")
	peerID := flag.String("peer-id", "", "Single peer ID (legacy flag)")
	config := swim.DefaultConfig()
	vnodes := flag.Int("vnodes", 128, "Virtual nodes per ring member")
	view := flag.Bool("view", false, "Print membership and sample key ownership every 2s")
	flag.DurationVar(&config.ProbeInterval, "probe-interval", config.ProbeInterval, "Time between probes")
	flag.DurationVar(&config.DirectTimeout, "probe-timeout", config.DirectTimeout, "Direct acknowledgement timeout")
	flag.DurationVar(&config.IndirectTimeout, "indirect-timeout", config.IndirectTimeout, "Indirect acknowledgement timeout")
	flag.DurationVar(&config.SuspectTimeout, "suspect-timeout", config.SuspectTimeout, "Time a suspicion lasts before dead")
	flag.IntVar(&config.Helpers, "helpers", config.Helpers, "Maximum indirect probe helpers")
	dropPingFrom := flag.String("drop-ping-from", "", "Demo: ignore incoming pings from these comma-separated node IDs")
	flag.Parse()
	if *vnodes < 1 || *vnodes > 4096 {
		return fmt.Errorf("vnodes must be between 1 and 4096")
	}

	if strings.TrimSpace(*id) == "" {
		return fmt.Errorf("local node ID must not be empty")
	}
	if (*peer == "") != (*peerID == "") {
		return fmt.Errorf("supply both -peer and -peer-id")
	}
	if *peers != "" && *peer != "" {
		return fmt.Errorf("use either -peers or the single-peer flags")
	}
	input := *peers
	if *peer != "" {
		input = *peerID + "=" + *peer
	}
	members, err := parsePeers(input, *id)
	if err != nil {
		return err
	}
	localAddr, err := resolveAddress(*addr)
	if err != nil {
		return err
	}
	for _, member := range members {
		if member.Addr == localAddr {
			return fmt.Errorf("peer %s uses the local address", member.ID)
		}
	}
	self := swim.Member{ID: *id, Addr: localAddr, Status: swim.Alive}
	members[self.ID] = self
	node := swim.Node{Info: self, Members: members}

	conn, err := swim.Listen(localAddr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	defer conn.Close()
	logf := func(format string, args ...any) {
		fmt.Printf("[%s] %s\n", *id, fmt.Sprintf(format, args...))
	}
	send := func(msg swim.Message, destination net.Addr) error {
		data, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		_, err = conn.WriteTo(data, destination)
		return err
	}
	protocol, err := swim.NewProtocol(&node, config, send, logf)
	if err != nil {
		return err
	}
	routing := newRouting(members, *vnodes, logf)
	protocol.OnStatusChange = routing.update
	var viewC <-chan time.Time
	if *view {
		refresh := time.NewTicker(2 * time.Second)
		defer refresh.Stop()
		viewC = refresh.C
	}
	ignoredPings := make(map[string]bool)
	for _, name := range strings.Split(*dropPingFrom, ",") {
		name = strings.TrimSpace(name)
		if name != "" {
			ignoredPings[name] = true
		}
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	messages := make(chan swim.ReceivedMessage, 64)
	errors := make(chan error, 1)
	done := make(chan struct{})
	go func() {
		defer close(done)
		receive(ctx, conn, messages, errors, logf)
	}()
	defer func() {
		stop()
		conn.Close() // Unblock ReadFrom before waiting for the receiver.
		<-done
	}()

	clock := time.NewTicker(25 * time.Millisecond)
	defer clock.Stop()
	protocol.Tick(time.Now())
	logf("listening on %s, known peers=%d", localAddr, len(members)-1)
	for {
		select {
		case incoming := <-messages:
			if incoming.Message.Type == "ping" && ignoredPings[incoming.Message.From] {
				logf("demo: dropped ping from %s", incoming.Message.From)
				continue
			}
			protocol.Handle(incoming, time.Now())
		case <-clock.C:
			protocol.Tick(time.Now())
		case <-viewC:
			routing.show(members)
		case err := <-errors:
			if ctx.Err() != nil {
				return nil
			}
			return err
		case <-ctx.Done():
			logf("stopping")
			return nil
		}
	}
}

func receive(ctx context.Context, conn net.PacketConn, messages chan<- swim.ReceivedMessage, errors chan<- error, logf func(string, ...any)) {
	buffer := make([]byte, 65535)
	for {
		n, sender, err := conn.ReadFrom(buffer)
		if err != nil {
			select {
			case errors <- fmt.Errorf("read packet: %w", err):
			case <-ctx.Done():
			}
			return
		}
		var msg swim.Message
		if err := json.Unmarshal(buffer[:n], &msg); err != nil {
			logf("ignored malformed packet from %s: %v", sender, err)
			continue
		}
		select {
		case messages <- swim.ReceivedMessage{Message: msg, Sender: sender}:
		case <-ctx.Done():
			return
		}
	}
}
