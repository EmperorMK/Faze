package sst

import (
	"bytes"
	"fmt"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

func benchWalkFile(b *testing.B, uncached bool) {
	b.Helper()
	path := b.TempDir() + "/walk.sst"
	w, err := NewWriter(path, 0, nil)
	if err != nil {
		b.Fatal(err)
	}
	val := bytes.Repeat([]byte("v"), 512)
	for i := 0; i < 400; i++ {
		w.Add(core.Entry{Key: []byte(fmt.Sprintf("key%04d", i)), Value: val, Seq: uint64(i + 1)})
	}
	if err := w.Finish(); err != nil {
		b.Fatal(err)
	}
	r, err := Open(path, nil, 0)
	if err != nil {
		b.Fatal(err)
	}
	defer r.Close()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var it *BlockIter
		if uncached {
			it = r.IterUncached()
		} else {
			it = r.Iter()
		}
		n := 0
		for it.Next() {
			n++
		}
		if n != 400 {
			b.Fatalf("walked %d entries, want 400", n)
		}
		it.Close()
	}
}

func BenchmarkIterWalkCached(b *testing.B)   { benchWalkFile(b, false) }
func BenchmarkIterWalkUncached(b *testing.B) { benchWalkFile(b, true) }
