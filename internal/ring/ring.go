package ring

import (
	"crypto/sha256"
	"encoding/binary"
	"sort"
	"strconv"
)

type point struct {
	position uint64
	owner    string
}

type Ring struct {
	replicas int
	points   []point
	members  map[string]bool
}

func hash(key string) uint64 {
	sum := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint64(sum[:8])
}

func New(replicas int, ids ...string) *Ring {
	if replicas < 1 {
		panic("ring requires at least one virtual node per member")
	}
	r := &Ring{replicas: replicas, members: make(map[string]bool)}
	for _, id := range ids {
		r.appendMember(id)
	}
	r.sortPoints()
	return r
}

func (r *Ring) appendMember(id string) bool {
	if id == "" || r.members[id] {
		return false
	}
	r.members[id] = true
	for i := 0; i < r.replicas; i++ {
		pos := hash(id + "#" + strconv.Itoa(i))
		r.points = append(r.points, point{pos, id})
	}
	return true
}

func (r *Ring) sortPoints() {
	sort.Slice(r.points, func(i, j int) bool {
		a, b := r.points[i], r.points[j]
		if a.position == b.position {
			return a.owner < b.owner
		}
		return a.position < b.position
	})
}

func (r *Ring) Add(id string) bool {
	if !r.appendMember(id) {
		return false
	}
	r.sortPoints()
	return true
}

func (r *Ring) Remove(id string) bool {
	if !r.members[id] {
		return false
	}
	delete(r.members, id)
	kept := r.points[:0]
	for _, p := range r.points {
		if p.owner != id {
			kept = append(kept, p)
		}
	}
	clear(r.points[len(kept):])
	r.points = kept
	return true
}

func (r *Ring) Lookup(key string) (string, bool) {
	if len(r.points) == 0 {
		return "", false
	}
	pos := hash(key)
	i := sort.Search(len(r.points), func(i int) bool { return r.points[i].position >= pos })
	if i == len(r.points) {
		i = 0
	}
	return r.points[i].owner, true
}
