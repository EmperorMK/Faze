package faze

import (
	"bytes"
	"fmt"
	"testing"
)

// Copy-elimination micro-benchmarks: every value here is value-log
// bound (above ValueLogThreshold), which is exactly where the audit's
// item 3 removed double copies from Get and Scan and where the key-only
// walk avoids materializing values at all.

func copyBenchDB(b *testing.B) (*DB, func()) {
	opts := Options{}
	opts.ValueLogThreshold = 1 << 20 // 1 MiB: every value below goes to the log
	d, done := benchDB(b, opts)
	val := bytes.Repeat([]byte("x"), 2<<20) // 2 MiB
	for i := 0; i < 100; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%04d", i)), val); err != nil {
			b.Fatal(err)
		}
	}
	return d, done
}

func BenchmarkGetVLog(b *testing.B) {
	d, done := copyBenchDB(b)
	defer done()
	key := []byte("k0050")
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := d.Get(key); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkScanVLog(b *testing.B) {
	d, done := copyBenchDB(b)
	defer done()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := d.Scan(nil, nil)
		if err != nil || len(out) != 100 {
			b.Fatalf("scan: %v %d", err, len(out))
		}
	}
}

func BenchmarkKeysVLog(b *testing.B) {
	d, done := copyBenchDB(b)
	defer done()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := d.Keys(nil, nil)
		if err != nil || len(out) != 100 {
			b.Fatalf("keys: %v %d", err, len(out))
		}
	}
}
