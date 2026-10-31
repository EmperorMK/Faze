package wal

import (
	"os"
	"path/filepath"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

// FuzzReplay feeds arbitrary bytes to the WAL recovery path. A corrupt
// or truncated segment may yield an error, but must never panic.
func FuzzReplay(f *testing.F) {
	dir := f.TempDir()
	w, err := Open(filepath.Join(dir, "wal.log"), true, nil)
	if err != nil {
		f.Fatalf("build seed wal: %v", err)
	}
	for i := 0; i < 5; i++ {
		if err := w.Append(Record{Seq: uint64(i + 1), Entries: []core.Entry{
			{Key: []byte("k"), Value: []byte("v"), Seq: uint64(i + 1), Kind: core.KindPut},
		}}); err != nil {
			f.Fatalf("append: %v", err)
		}
	}
	if err := w.Close(); err != nil {
		f.Fatalf("close: %v", err)
	}
	seed, err := os.ReadFile(filepath.Join(dir, "wal.log"))
	if err != nil {
		f.Fatalf("read seed: %v", err)
	}
	f.Add(seed)
	f.Add([]byte(nil))
	f.Add([]byte{0x00})
	f.Add([]byte("garbage that is not a wal at all"))

	f.Fuzz(func(t *testing.T, data []byte) {
		dir := t.TempDir()
		path := filepath.Join(dir, "wal.log")
		if err := os.WriteFile(path, data, 0644); err != nil {
			t.Skip()
		}
		recs, _, _ := Replay(path, nil)
		for _, r := range recs {
			for _, e := range r.Entries {
				_ = e.Key
				_ = e.Value
			}
		}
	})
}
