package swim

import (
	"fmt"
	"math/rand"
	"net"
	"sort"
	"time"
)

type Config struct {
	ProbeInterval   time.Duration
	DirectTimeout   time.Duration
	IndirectTimeout time.Duration
	SuspectTimeout  time.Duration
	Helpers         int
}

func DefaultConfig() Config {
	return Config{
		ProbeInterval:   2 * time.Second,
		DirectTimeout:   time.Second,
		IndirectTimeout: time.Second,
		SuspectTimeout:  5 * time.Second,
		Helpers:         3,
	}
}

type pendingProbe struct {
	seq         uint64
	incarnation uint64
	target      string
	deadline    time.Time
	indirect    bool
	helpers     map[string]bool
}

type relayProbe struct {
	requester  string
	requestSeq uint64
	target     string
	deadline   time.Time
}

// Protocol is owned by the main event loop. Its methods must not run concurrently.
type Protocol struct {
	OnStatusChange func(Member)
	node           *Node
	config         Config
	addresses      map[string]net.Addr
	peerIDs        []string
	send           func(Message, net.Addr) error
	logf           func(string, ...any)
	random         *rand.Rand
	seq            uint64
	pending        *pendingProbe
	relays         map[uint64]relayProbe
	suspicions     map[string]time.Time
	nextProbe      time.Time
	gossip         map[string]gossipUpdate
}

func NewProtocol(node *Node, config Config, send func(Message, net.Addr) error, logf func(string, ...any)) (*Protocol, error) {
	if node == nil || node.Info.ID == "" || send == nil {
		return nil, fmt.Errorf("node ID and send function are required")
	}
	if config.ProbeInterval <= 0 || config.DirectTimeout <= 0 || config.IndirectTimeout <= 0 || config.SuspectTimeout <= 0 || config.Helpers < 0 {
		return nil, fmt.Errorf("timeouts and interval must be positive, helpers must be nonnegative")
	}
	if logf == nil {
		logf = func(string, ...any) {}
	}
	p := &Protocol{
		node: node, config: config, send: send, logf: logf,
		addresses:  make(map[string]net.Addr),
		relays:     make(map[uint64]relayProbe),
		suspicions: make(map[string]time.Time),
		gossip:     make(map[string]gossipUpdate),
		random:     rand.New(rand.NewSource(time.Now().UnixNano())),
	}
	for id, member := range node.Members {
		if id == "" || len(id) > 128 || id != member.ID || statusRank(member.Status) == 0 {
			return nil, fmt.Errorf("invalid membership ID %q", id)
		}
		addr, err := net.ResolveUDPAddr("udp4", member.Addr)
		if err != nil || addr.Port == 0 || addr.IP == nil || addr.IP.IsUnspecified() {
			return nil, fmt.Errorf("invalid member address for %s: %q", id, member.Addr)
		}
		p.addresses[id] = addr
		if id != node.Info.ID {
			p.peerIDs = append(p.peerIDs, id)
		}
	}
	sort.Strings(p.peerIDs)
	if self, ok := node.Members[node.Info.ID]; !ok || self != node.Info || self.Status != Alive {
		return nil, fmt.Errorf("local member must match node identity and be alive")
	}
	p.queueUpdate(node.Info)
	return p, nil
}

func (p *Protocol) emit(kind, target string, seq uint64, destination string) {
	msg := Message{Type: kind, From: p.node.Info.ID, Seq: seq, Target: target}
	msg.Updates = p.piggyback(msg, destination)
	if err := p.send(msg, p.addresses[destination]); err != nil {
		p.logf("send %s to %s failed: %v", kind, destination, err)
		return
	}
	p.sentUpdates(msg.Updates)
}

func (p *Protocol) Tick(now time.Time) {
	p.expire(now)
	if p.nextProbe.IsZero() {
		p.nextProbe = now.Add(p.config.ProbeInterval)
	}
	if now.Before(p.nextProbe) {
		return
	}
	p.nextProbe = now.Add(p.config.ProbeInterval)
	if p.pending != nil {
		return
	}
	peers := p.candidates("", false)
	if len(peers) > 0 {
		p.startProbe(peers[0], now)
	}
}

func (p *Protocol) startProbe(target string, now time.Time) {
	p.seq++
	p.pending = &pendingProbe{seq: p.seq, incarnation: p.node.Members[target].Incarnation, target: target, deadline: now.Add(p.config.DirectTimeout)}
	p.logf("ping %s seq=%d", target, p.seq)
	p.emit("ping", "", p.seq, target)
}

func (p *Protocol) Handle(received ReceivedMessage, now time.Time) {
	p.expire(now)
	msg := received.Message
	expected, known := p.addresses[msg.From]
	if !known || received.Sender == nil || expected.String() != received.Sender.String() || msg.Seq == 0 || msg.From == p.node.Info.ID {
		return
	}
	if msg.Type != "ping" && msg.Type != "ack" && msg.Type != "ping-req" && msg.Type != "indirect-ack" {
		return
	}
	if len(msg.Updates) > maxPiggybackUpdates {
		return
	}
	for _, update := range msg.Updates {
		p.mergeUpdate(update, now)
	}
	switch msg.Type {
	case "ping":
		p.emit("ack", "", msg.Seq, msg.From)
	case "ack":
		if relay, ok := p.relays[msg.Seq]; ok && relay.target == msg.From {
			delete(p.relays, msg.Seq)
			p.emit("indirect-ack", relay.target, relay.requestSeq, relay.requester)
			return
		}
		if p.pending != nil && p.pending.seq == msg.Seq && p.pending.target == msg.From {
			p.succeeded("direct")
		}
	case "ping-req":
		member, ok := p.node.Members[msg.Target]
		if !ok || member.Status == Dead || msg.Target == p.node.Info.ID || msg.Target == msg.From {
			return
		}
		for _, relay := range p.relays {
			if relay.requester == msg.From && relay.requestSeq == msg.Seq {
				return
			}
		}
		p.seq++
		p.relays[p.seq] = relayProbe{requester: msg.From, requestSeq: msg.Seq, target: msg.Target, deadline: now.Add(p.config.IndirectTimeout)}
		p.logf("helping %s probe %s seq=%d relay=%d", msg.From, msg.Target, msg.Seq, p.seq)
		p.emit("ping", "", p.seq, msg.Target)
	case "indirect-ack":
		probe := p.pending
		if probe != nil && probe.indirect && probe.seq == msg.Seq && probe.target == msg.Target && probe.helpers[msg.From] {
			p.succeeded("indirect")
		}
	}
}

func (p *Protocol) succeeded(path string) {
	probe := p.pending
	p.logf("probe succeeded target=%s seq=%d via=%s", probe.target, probe.seq, path)
	// Only a newer alive update can refute suspicion; an ack has no version.
	p.pending = nil
}

func (p *Protocol) expire(now time.Time) {
	for seq, relay := range p.relays {
		if !now.Before(relay.deadline) {
			delete(p.relays, seq)
		}
	}
	probe := p.pending
	if probe != nil && !now.Before(probe.deadline) {
		if !probe.indirect {
			probe.indirect = true
			// Preserve the original absolute deadline even if the event loop was delayed.
			probe.deadline = probe.deadline.Add(p.config.IndirectTimeout)
			probe.helpers = make(map[string]bool)
			helpers := p.candidates(probe.target, true)
			if len(helpers) > p.config.Helpers {
				helpers = helpers[:p.config.Helpers]
			}
			for _, id := range helpers {
				probe.helpers[id] = true
			}
			if len(helpers) == 0 {
				probe.deadline = probe.deadline.Add(-p.config.IndirectTimeout)
			} else if now.Before(probe.deadline) {
				p.logf("direct timeout target=%s seq=%d helpers=%v", probe.target, probe.seq, helpers)
				for _, id := range helpers {
					p.emit("ping-req", probe.target, probe.seq, id)
				}
			}
		}
		if !now.Before(probe.deadline) {
			member := p.node.Members[probe.target]
			if member.Status == Alive && member.Incarnation == probe.incarnation {
				p.setStatus(probe.target, Suspect)
				p.suspicions[probe.target] = probe.deadline.Add(p.config.SuspectTimeout)
			}
			p.logf("probe failed target=%s seq=%d", probe.target, probe.seq)
			p.pending = nil
		}
	}
	for id, deadline := range p.suspicions {
		if !now.Before(deadline) {
			p.setStatus(id, Dead)
			delete(p.suspicions, id)
			if p.pending != nil && p.pending.target == id {
				p.pending = nil
			}
		}
	}
}

func (p *Protocol) setStatus(id, status string) {
	member := p.node.Members[id]
	p.logf("member %s: %s -> %s", id, member.Status, status)
	member.Status = status
	p.recordMember(member)
}

func (p *Protocol) recordMember(member Member) {
	old := p.node.Members[member.ID]
	p.node.Members[member.ID] = member
	p.queueUpdate(member)
	if p.OnStatusChange != nil && old.Status != member.Status {
		p.OnStatusChange(member)
	}
}

func (p *Protocol) candidates(exclude string, helpersOnly bool) []string {
	ids := make([]string, 0, len(p.peerIDs))
	for _, id := range p.peerIDs {
		status := p.node.Members[id].Status
		if id == exclude || status == Dead || (helpersOnly && status != Alive) {
			continue
		}
		ids = append(ids, id)
	}
	p.random.Shuffle(len(ids), func(i, j int) { ids[i], ids[j] = ids[j], ids[i] })
	return ids
}
