package swim

import (
	"fmt"
	"math/rand"
	"testing"
	"time"

	"swim/internal/inference"
)

type traffic struct {
	hits, served, failed int
	load                 map[string]int
}

func TestInferenceRouting(t *testing.T) {
	rng := rand.New(rand.NewSource(42))
	prompts := make([]string, 10000)
	for i := range prompts {
		doc := rng.Intn(64)
		if rng.Intn(10) == 0 {
			doc = 64 + i
		}
		prompts[i] = fmt.Sprintf("System: Answer using document %d.\nUser: Question %d", doc, i)
	}
	t.Run("round-robin", func(t *testing.T) { replay(t, prompts, inference.RoundRobin) })
	t.Run("prefix", func(t *testing.T) { replay(t, prompts, inference.PrefixAffinity) })
}

func replay(t *testing.T, prompts []string, policy func([]string) *inference.Router) {
	c, ids := simulation(t, 5)
	const interval = 10 * time.Millisecond
	start := c.now
	router := policy(ids)
	workers := make(map[string]*inference.Worker)
	for _, id := range ids {
		workers[id] = inference.NewWorker(32)
	}

	victim := ids[4]
	crash := len(prompts) / 2
	removed := -1
	observer := c.protocols[ids[0]]
	observer.OnStatusChange = func(m Member) {
		if m.Status == Dead {
			if m.ID != victim || workers[victim] != nil {
				t.Fatalf("false death: %s", m.ID)
			}
			router.Remove(m.ID)
			removed = int(c.now.Sub(start) / interval)
		}
	}

	var windows [4]traffic
	for i := range windows {
		windows[i].load = make(map[string]int)
	}
	for i, prompt := range prompts {
		if i == crash {
			delete(workers, victim)
		}
		c.now = start.Add(time.Duration(i) * interval)
		for _, id := range ids {
			if workers[id] != nil {
				c.protocols[id].Tick(c.now)
			}
		}
		c.deliver(t, func(p testPacket) bool { return workers[p.to] == nil })

		var window *traffic
		switch {
		case i < crash:
			window = &windows[0]
		case removed < 0:
			window = &windows[1]
		case i < removed+100:
			window = &windows[2]
		default:
			window = &windows[3]
		}
		id, ok := router.Route(prompt)
		if !ok {
			t.Fatal("no route despite live workers")
		}
		worker := workers[id]
		if worker == nil {
			if id != victim || removed >= 0 {
				t.Fatalf("invalid route to %s", id)
			}
			window.failed++
			continue
		}
		window.served++
		window.load[id]++
		if worker.Handle(prompt) {
			window.hits++
		}
	}
	if removed < crash || windows[2].served != 100 || windows[3].served == 0 {
		t.Fatal("missing SWIM removal or post-failure traffic")
	}
	t.Logf("SWIM removed %s after %v", victim, time.Duration(removed-crash)*interval)
	for i, label := range []string{"healthy", "awaiting detection", "first 100 after removal", "remaining"} {
		w := windows[i]
		if w.served == 0 {
			t.Fatalf("no traffic in %s", label)
		}
		t.Logf("%s: %d/%d hits (%.2f%%), %d failed, served per worker %v", label, w.hits, w.served, 100*float64(w.hits)/float64(w.served), w.failed, w.load)
	}
}
