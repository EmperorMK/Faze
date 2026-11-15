package memtable

import (
	"encoding/binary"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

func benchKey(i int) []byte {
	k := make([]byte, 9)
	binary.LittleEndian.PutUint64(k, uint64(i))
	k[8] = '-'
	return k
}

func benchVal() []byte { return make([]byte, 64) }

func BenchmarkMemtablePut(b *testing.B) {
	m := New()
	ents := make([]core.Entry, b.N)
	for i := range ents {
		ents[i] = core.Entry{Key: benchKey(i), Value: benchVal(), Seq: uint64(i + 1)}
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		m.Put(ents[i])
	}
}

func BenchmarkMemtableGet(b *testing.B) {
	m := New()
	const n = 100000
	for i := 0; i < n; i++ {
		m.Put(core.Entry{Key: benchKey(i), Value: benchVal(), Seq: uint64(i + 1)})
	}
	probes := make([][]byte, 4096)
	for i := range probes {
		probes[i] = benchKey(i % n)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		j := i % len(probes) // key and seq must share one index
		if _, ok := m.Get(probes[j], uint64(j+1)); !ok {
			b.Fatal("miss")
		}
	}
}

func BenchmarkMemtableIterWalk(b *testing.B) {
	m := New()
	const n = 50000
	for i := 0; i < n; i++ {
		m.Put(core.Entry{Key: benchKey(i), Value: benchVal(), Seq: uint64(i + 1)})
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		count := 0
		for it := m.Iter(); it.Next(); {
			_ = it.Entry()
			count++
		}
		if count != n {
			b.Fatalf("walked %d, want %d", count, n)
		}
	}
}
