package inference

import "slices"

type Worker struct {
	recent []string
}

func NewWorker(capacity int) *Worker {
	return &Worker{recent: make([]string, 0, capacity)}
}

// Keep the most recently used prefix last. Each entry models one cached context.
func (w *Worker) Handle(prompt string) bool {
	if cap(w.recent) == 0 {
		return false
	}
	key := Prefix(prompt)
	i := slices.Index(w.recent, key)
	if i >= 0 {
		w.recent = slices.Delete(w.recent, i, i+1)
	} else if len(w.recent) == cap(w.recent) {
		w.recent = slices.Delete(w.recent, 0, 1)
	}
	w.recent = append(w.recent, key)
	return i >= 0
}
