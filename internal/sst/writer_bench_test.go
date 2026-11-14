package sst

import (
	"fmt"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

func benchWriterAdds(b *testing.B, versions int) {
	dir := b.TempDir()
	w, err := NewWriter(dir+"/b.sst", 0, nil)
	if err != nil {
		b.Fatal(err)
	}
	val := make([]byte, 64)
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		k := fmt.Sprintf("key-%08d", i/versions)
		w.Add(core.Entry{Key: []byte(k), Value: val, Seq: uint64(b.N + 1 - i)})
	}
	b.StopTimer()
	if err := w.Finish(); err != nil {
		b.Fatal(err)
	}
}

// The common compaction case: one version per key.
func BenchmarkWriterAddSingleVersion(b *testing.B) { benchWriterAdds(b, 1) }

// The case a pinned snapshot creates: two versions per key, newer first.
func BenchmarkWriterAddMultiVersion(b *testing.B) { benchWriterAdds(b, 2) }
