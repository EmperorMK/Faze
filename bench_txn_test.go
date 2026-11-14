package faze

import (
	"fmt"
	"testing"
)

// Txn.Get benches over the deep store: after item 5 the read routes
// through d.getEntry (span/bloom prechecks, sorted level views) instead
// of the duplicate per-file walk.

func BenchmarkTxnGetMiss(b *testing.B) {
	d, done := deepBenchDB(b, 30)
	defer done()
	miss := make([][]byte, 512)
	for i := range miss {
		miss[i] = []byte(fmt.Sprintf("k%06d", i*15+7))
	}
	tx := d.NewTxn()
	defer tx.Commit()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := tx.Get(miss[i%len(miss)]); err != ErrNotFound {
			b.Fatalf("miss Get: %v", err)
		}
	}
}

func BenchmarkTxnGetHit(b *testing.B) {
	d, done := deepBenchDB(b, 30)
	defer done()
	hit := make([][]byte, 400)
	for i := range hit {
		hit[i] = []byte(fmt.Sprintf("k%06d", i*20))
	}
	tx := d.NewTxn()
	defer tx.Commit()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := tx.Get(hit[i%len(hit)]); err != nil {
			b.Fatalf("hit Get: %v", err)
		}
	}
}
