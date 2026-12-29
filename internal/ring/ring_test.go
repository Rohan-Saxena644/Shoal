package ring

import (
	"strconv"
	"testing"
)

func TestKeyMovement(t *testing.T) {
	const keys = 100000
	for _, replicas := range []int{1, 32, 128, 512} {
		r := New(replicas, "a", "b", "c", "d")
		five := New(replicas, "e", "d", "c", "b", "a")
		before := make([]string, keys)
		for i := range before {
			before[i], _ = r.Lookup(strconv.Itoa(i))
		}
		if !r.Add("e") || r.Add("e") {
			t.Fatal("unexpected join result")
		}
		counts := map[string]int{}
		moved := 0
		for i, old := range before {
			key := strconv.Itoa(i)
			owner, ok := r.Lookup(key)
			other, _ := five.Lookup(key)
			if !ok || owner != other {
				t.Fatalf("membership order affected key %s", key)
			}
			counts[owner]++
			if owner != old {
				if owner != "e" {
					t.Fatalf("join moved key %s between existing owners", key)
				}
				moved++
			}
		}
		if len(counts) != 5 || moved == 0 {
			t.Fatal("missing owner")
		}
		if !r.Remove("e") || r.Remove("e") {
			t.Fatal("unexpected leave result")
		}
		for i, old := range before {
			if owner, _ := r.Lookup(strconv.Itoa(i)); owner != old {
				t.Fatalf("leave failed to restore key %d", i)
			}
		}
		t.Logf("%d vnodes: %v; e join/leave moved %d/%d", replicas, counts, moved, keys)
	}
}

func TestEmptyAndWraparound(t *testing.T) {
	r := New(1)
	if _, ok := r.Lookup("x"); ok {
		t.Fatal("empty ring returned an owner")
	}
	r.Add("a")
	r.Add("b")
	for i := 0; i < 1000; i++ {
		key := strconv.Itoa(i)
		if hash(key) > r.points[1].position {
			if got, _ := r.Lookup(key); got != r.points[0].owner {
				t.Fatal("lookup did not wrap")
			}
			return
		}
	}
	t.Fatal("no wraparound sample")
}
