package inference

import (
	"slices"
	"strings"

	"swim/internal/ring"
)

type Router struct {
	workers []string
	next    int
	ring    *ring.Ring
}

func RoundRobin(ids []string) *Router {
	return &Router{workers: slices.Clone(ids)}
}

func PrefixAffinity(ids []string) *Router {
	return &Router{ring: ring.New(128, ids...)}
}

// The simulated prompts use an explicit boundary between context and question.
func Prefix(prompt string) string {
	context, _, _ := strings.Cut(prompt, "\nUser: ")
	return context
}

func (r *Router) Route(prompt string) (string, bool) {
	if r.ring != nil {
		return r.ring.Lookup(Prefix(prompt))
	}
	if len(r.workers) == 0 {
		return "", false
	}
	id := r.workers[r.next]
	r.next = (r.next + 1) % len(r.workers)
	return id, true
}

func (r *Router) Remove(id string) {
	if r.ring != nil {
		r.ring.Remove(id)
		return
	}
	if i := slices.Index(r.workers, id); i >= 0 {
		r.workers = slices.Delete(r.workers, i, i+1)
		if i < r.next {
			r.next--
		}
		if r.next == len(r.workers) {
			r.next = 0
		}
	}
}
