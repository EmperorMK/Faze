package faze

import (
	"bytes"
	"fmt"
	"os"
	"testing"
)

// Deep-level benches: Get and Scan over a compacted store whose levels
// hold many small files. The first-key-sorted view turns the per-level
// file walk into a binary search and bounds each scan's sources.

func deepBenchDB(b *testing.B, rounds int) (*DB, func()) {
	dir, _ := os.MkdirTemp("", "fazebench")
	opts := Options{Dir: dir, MemTableSize: 32 << 10, L0Trigger: 4, SSTMaxSize: 32 << 10}
	d, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	done := func() {
		d.Close()
		os.RemoveAll(dir)
	}
	val := make([]byte, 64)
	for i := range val {
		val[i] = 'v'
	}
	for r := 0; r < rounds; r++ {
		for i := 0; i < 400; i++ {
			key := []byte(fmt.Sprintf("k%06d", i*20))
			if err := d.Put(key, val); err != nil {
				b.Fatal(err)
			}
		}
	}
	d.CompactFull()
	return d, done
}

// BenchmarkDeepGetMiss reads keys no round wrote (never a multiple of
// 20) that still fall inside the store's span, so every level's file
// set is consulted.
func BenchmarkDeepGetMiss(b *testing.B) {
	d, done := deepBenchDB(b, 30)
	defer done()
	miss := make([][]byte, 512)
	for i := range miss {
		miss[i] = []byte(fmt.Sprintf("k%06d", i*15+7))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Get(miss[i%len(miss)]); err == nil {
			b.Fatal("unexpected hit")
		}
	}
}

// BenchmarkDeepGetHitDeep reads the oldest keys, which compaction has
// drained to the bottom level.
func BenchmarkDeepGetHitDeep(b *testing.B) {
	d, done := deepBenchDB(b, 30)
	defer done()
	hit := make([][]byte, 400)
	for i := range hit {
		hit[i] = []byte(fmt.Sprintf("k%06d", i*20))
	}
	val := bytes.Repeat([]byte("v"), 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		v, err := d.Get(hit[i%len(hit)])
		if err != nil || !bytes.Equal(v, val) {
			b.Fatal("bad hit")
		}
	}
}

// BenchmarkDeepScanNarrow scans a bounded span in the middle of the
// keyspace.
func BenchmarkDeepScanNarrow(b *testing.B) {
	d, done := deepBenchDB(b, 30)
	defer done()
	start, end := []byte("k003000"), []byte("k003500")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		es, err := d.Scan(start, end)
		if err != nil || len(es) == 0 {
			b.Fatalf("bad scan: %v, %d entries", err, len(es))
		}
	}
}
