package swim

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"testing"
	"time"
)

func simulation(t testing.TB, n int) (*testCluster, []string) {
	ids := make([]string, n)
	for i := range ids {
		ids[i] = fmt.Sprintf("node-%03d", i)
	}
	c := newTestCluster(t, ids...)
	for i, id := range ids {
		p := c.protocols[id]
		p.config = DefaultConfig()
		p.random = rand.New(rand.NewSource(int64(i + 1)))
		p.Tick(c.now)
	}
	return c, ids
}

func BenchmarkHealthyRound(b *testing.B) {
	for _, n := range []int{10, 100, 200} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			c, ids := simulation(b, n)
			b.ReportAllocs()
			for b.Loop() {
				c.now = c.now.Add(DefaultConfig().ProbeInterval)
				for _, id := range ids {
					c.protocols[id].Tick(c.now)
				}
				c.deliver(b, nil)
			}
			b.ReportMetric(float64(b.N)*float64(n)/b.Elapsed().Seconds(), "probes/s")
		})
	}
}

func TestCrashTraffic(t *testing.T) {
	c, ids := simulation(t, 100)
	victim := ids[99]
	start := c.now
	packets, bytes := 0, 0
	var first time.Duration
	for step := 1; step <= 2400; step++ {
		elapsed := time.Duration(step) * 25 * time.Millisecond
		c.now = start.Add(elapsed)
		for _, id := range ids[:99] {
			c.protocols[id].Tick(c.now)
		}
		c.deliver(t, func(p testPacket) bool {
			data, err := json.Marshal(p.message)
			if err != nil {
				t.Fatal(err)
			}
			packets++
			bytes += len(data)
			return p.to == victim
		})
		dead := 0
		for _, id := range ids[:99] {
			if c.nodes[id].Members[victim].Status == Dead {
				dead++
			}
		}
		if dead > 0 && first == 0 {
			first = elapsed
		}
		if dead == 99 {
			for _, id := range ids[:99] {
				for _, other := range ids[:99] {
					if c.nodes[id].Members[other].Status != Alive {
						t.Fatalf("%s sees healthy %s as unavailable", id, other)
					}
				}
			}
			t.Logf("first dead %v, all survivors %v, %d packets, %d JSON bytes, %.2f packets/s/survivor", first, elapsed, packets, bytes, float64(packets)/99/elapsed.Seconds())
			return
		}
	}
	t.Fatal("survivors did not converge within 60 simulated seconds")
}
