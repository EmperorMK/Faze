package wal

import (
	"path/filepath"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

// Buffered append throughput on an encrypted WAL: the v4 framing (count
// word flag + per-entry 8-byte write time) adds 8 bytes per entry.
func BenchmarkWALEncryptedAppend(b *testing.B) {
	cfg, err := encrypt.NewConfig([]byte("bench-secret"))
	if err != nil {
		b.Fatal(err)
	}
	w, err := Open(filepath.Join(b.TempDir(), "wal.log"), false, cfg)
	if err != nil {
		b.Fatal(err)
	}
	defer w.Close()
	rec := Record{Seq: 1, Entries: []core.Entry{
		{Key: []byte("key-000000123"), Value: make([]byte, 64), Seq: 1, WriteTime: 1700000000123456789},
	}}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		rec.Seq = uint64(i + 1)
		if err := w.Append(rec); err != nil {
			b.Fatal(err)
		}
	}
}
