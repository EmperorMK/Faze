package faze

import (
	"fmt"
	"testing"
)

// L0 benches: Get over a level of many overlapping files. Without the
// span/bloom prechecks every miss decodes a block per file; with them,
// in-memory checks skip files that cannot hold the key.

func l0BenchDB(b *testing.B, rounds int) (*DB, func()) {
	d, done := benchDB(b, Options{MemTableSize: 32 << 10, L0Trigger: 64})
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
	return d, done
}

func BenchmarkL0GetMiss(b *testing.B) {
	d, done := l0BenchDB(b, 12) // 12 L0 files
	defer done()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// i*20+10 is inside every file's span but never written:
		// only the bloom filter can reject it.
		key := []byte(fmt.Sprintf("k%06d", (i%400)*20+10))
		if _, err := d.Get(key); err != ErrNotFound {
			b.Fatalf("miss Get: err=%v want ErrNotFound", err)
		}
	}
}

func BenchmarkL0GetHit(b *testing.B) {
	d, done := l0BenchDB(b, 12)
	defer done()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		// Round-0 keys: the walk passes 11 newer files before the hit.
		key := []byte(fmt.Sprintf("k%06d", (i%400)*20))
		v, err := d.Get(key)
		if err != nil || len(v) != 64 {
			b.Fatalf("hit Get: err=%v len=%d", err, len(v))
		}
	}
}

func BenchmarkL0Scan(b *testing.B) {
	d, done := l0BenchDB(b, 12)
	defer done()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		start := []byte(fmt.Sprintf("k%06d", (i%40)*100))
		end := []byte(fmt.Sprintf("k%06d", (i%40)*100+180))
		// ~9 hits out of a 180-wide span: most files contribute nothing.
		if _, err := d.Scan(start, end); err != nil {
			b.Fatal(err)
		}
	}
}
