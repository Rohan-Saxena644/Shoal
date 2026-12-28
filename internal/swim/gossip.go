package swim

import (
	"encoding/json"
	"sort"
	"time"
)

const maxPiggybackUpdates = 8
const maxGossipPacketBytes = 1200

type gossipUpdate struct {
	member Member
	sent   int
}

func statusRank(status string) int {
	switch status {
	case Alive:
		return 1
	case Suspect:
		return 2
	case Dead:
		return 3
	}
	return 0
}

func (p *Protocol) queueUpdate(member Member) {
	p.gossip[member.ID] = gossipUpdate{member: member}
}

// Merge only configured identities/addresses. Joining and address changes need
// a separate bootstrap policy; gossip here does not authorize new senders.
func (p *Protocol) mergeUpdate(update Member, now time.Time) {
	current, known := p.node.Members[update.ID]
	if !known || update.Addr != current.Addr || statusRank(update.Status) == 0 {
		return
	}
	if update.ID == p.node.Info.ID {
		if update.Incarnation < current.Incarnation || (update.Status == Alive && update.Incarnation == current.Incarnation) {
			return
		}
		// A live process refutes accusations about itself, never about another node.
		if update.Incarnation == ^uint64(0) {
			p.logf("cannot refute exhausted incarnation for %s", update.ID)
			return
		}
		current.Incarnation = update.Incarnation + 1
		current.Status = Alive
		p.node.Info = current
		p.node.Members[current.ID] = current
		p.queueUpdate(current)
		p.logf("refuting suspicion: alive incarnation=%d", current.Incarnation)
		return
	}
	if update.Incarnation < current.Incarnation ||
		(update.Incarnation == current.Incarnation && statusRank(update.Status) <= statusRank(current.Status)) {
		return
	}
	p.node.Members[update.ID] = update
	p.queueUpdate(update)
	delete(p.suspicions, update.ID)
	if update.Status == Suspect {
		p.suspicions[update.ID] = now.Add(p.config.SuspectTimeout)
	}
	if update.Status == Dead && p.pending != nil && p.pending.target == update.ID {
		p.pending = nil
	}
	p.logf("member %s: %s/%d -> %s/%d", update.ID, current.Status, current.Incarnation, update.Status, update.Incarnation)
}

// Always include self so a refutation reaches a peer even after its queued
// retransmissions run out. Prioritize accusations about the destination next.
func (p *Protocol) piggyback(msg Message, destination string) []Member {
	msg.Updates = []Member{p.node.Info}
	var ids []string
	for id := range p.gossip {
		if id != p.node.Info.ID {
			ids = append(ids, id)
		}
	}
	sort.Slice(ids, func(i, j int) bool {
		if (ids[i] == destination) != (ids[j] == destination) {
			return ids[i] == destination
		}
		left, right := p.gossip[ids[i]].sent, p.gossip[ids[j]].sent
		if left != right {
			return left < right
		}
		return ids[i] < ids[j]
	})
	for _, id := range ids {
		if len(msg.Updates) == maxPiggybackUpdates {
			break
		}
		msg.Updates = append(msg.Updates, p.gossip[id].member)
		data, _ := json.Marshal(msg)
		if len(data) > maxGossipPacketBytes {
			msg.Updates = msg.Updates[:len(msg.Updates)-1]
		}
	}
	return msg.Updates
}

func (p *Protocol) sentUpdates(updates []Member) {
	// Three times ceil(log2(N+1)) transmissions per changed member.
	limit := 0
	for n := len(p.node.Members); n > 0; n >>= 1 {
		limit += 3
	}
	for _, member := range updates {
		entry, exists := p.gossip[member.ID]
		if !exists || entry.member != member {
			continue
		}
		entry.sent++
		if entry.sent >= limit {
			delete(p.gossip, member.ID)
		} else {
			p.gossip[member.ID] = entry
		}
	}
}
