package inference

import "testing"

func TestRoundRobinRemoval(t *testing.T) {
	r := RoundRobin([]string{"a", "b", "c"})
	for _, want := range []string{"a", "b", "c", "a"} {
		if id, ok := r.Route("same"); !ok || id != want {
			t.Fatalf("got %q, expected %q", id, want)
		}
	}
	r.Remove("b")
	if id, ok := r.Route("same"); !ok || id != "c" {
		t.Fatal("skipped next surviving worker")
	}
	r.Remove("c")
	r.Remove("a")
	if _, ok := r.Route("same"); ok {
		t.Fatal("routed into an empty pool")
	}
}

func TestCacheRecency(t *testing.T) {
	w := NewWorker(2)
	for i, step := range []struct {
		prompt string
		hit    bool
	}{
		{"A\nUser: first", false}, {"B", false}, {"A\nUser: next", true},
		{"C", false}, {"A", true}, {"B", false},
	} {
		if w.Handle(step.prompt) != step.hit {
			t.Fatalf("unexpected cache result at request %d", i)
		}
	}
}

func TestPrefixOwnerFailure(t *testing.T) {
	ids := []string{"a", "b", "c"}
	r := PrefixAffinity(ids)
	cache := map[string]*Worker{"a": NewWorker(2), "b": NewWorker(2), "c": NewWorker(2)}
	first := "A\nUser: first"
	next := "A\nUser: next"
	owner, ok := r.Route(first)
	if !ok || cache[owner].Handle(first) {
		t.Fatal("expected a cold cache")
	}
	if id, _ := r.Route(next); id != owner || !cache[id].Handle(next) {
		t.Fatal("prefix was not reused")
	}
	r.Remove(owner)
	id, ok := r.Route(next)
	if !ok || id == owner || cache[id].Handle(next) || !cache[id].Handle(first) {
		t.Fatal("new owner should start cold and warm on reuse")
	}
}
