package ring

import (
	"strconv"
	"testing"
)

func BenchmarkRing(b *testing.B) {
	for _, n := range []int{10, 100, 200} {
		ids := make([]string, n)
		for i := range ids {
			ids[i] = "node-" + strconv.Itoa(i)
		}
		r := New(128, ids...)
		b.Run("Lookup/"+strconv.Itoa(n), func(b *testing.B) {
			keys := make([]string, 65536)
			for i := range keys {
				keys[i] = strconv.Itoa(i)
			}
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				r.Lookup(keys[i%len(keys)])
				i++
			}
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "lookups/s")
		})
		b.Run("RemoveAndReadd/"+strconv.Itoa(n), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				r.Remove(ids[0])
				r.Add(ids[0])
			}
		})
	}
}
