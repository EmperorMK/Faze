package faze

import (
	"bytes"
	"fmt"
	"testing"
)

// BenchmarkPutRotating writes with a small memtable so the DB rotates
// and flushes continuously; NoSync keeps WAL fsync out of the picture,
// so what it measures is what the flush machinery costs the writer.
func BenchmarkPutRotating(b *testing.B) {
	d, done := benchDB(b, Options{MemTableSize: 16 << 10, NoSync: true})
	defer done()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := []byte(fmt.Sprintf("t%07d", i))
		if err := d.Put(key, bytes.Repeat([]byte("v"), 64)); err != nil {
			b.Fatal(err)
		}
	}
}
