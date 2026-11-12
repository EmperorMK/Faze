package sst

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"gitlab.com/emperormk01/faze/internal/core"
)

// seedSST writes one valid table so the fuzzer starts from real format bytes.
func seedSST(t testing.TB) []byte {
	path := filepath.Join(t.TempDir(), "seed.sst")
	w, err := NewWriter(path, 4096, nil)
	if err != nil {
		t.Fatalf("new writer: %v", err)
	}
	for i := 0; i < 50; i++ {
		w.Add(core.Entry{
			Key:   []byte{byte('a' + i/26), byte('0' + i%26)},
			Value: []byte("value"),
			Seq:   uint64(i + 1),
			Kind:  core.KindPut,
		})
	}
	if err := w.Finish(); err != nil {
		t.Fatalf("finish: %v", err)
	}
	seed, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read seed: %v", err)
	}
	return seed
}

// FuzzOpen feeds arbitrary bytes to the table reader. An error is fine;
// a panic anywhere in the decoder is not.
func FuzzOpen(f *testing.F) {
	f.Add(seedSST(f))
	// A v3 file truncated inside its footer: the magic now sits 64 bytes
	// from EOF, which used to send Open down the legacy path and panic
	// reading footer[64:72]. Must return an error, never panic.
	trunc := seedSST(f)
	trunc = trunc[:len(trunc)-8]
	f.Add(trunc)
	f.Add([]byte(nil))
	f.Add([]byte("not a table"))

	f.Fuzz(func(t *testing.T, data []byte) {
		path := filepath.Join(t.TempDir(), "fuzz.sst")
		if err := os.WriteFile(path, data, 0644); err != nil {
			t.Skip()
		}
		r, err := Open(path, nil, 0)
		if err != nil {
			return
		}
		defer r.Close()
		for _, k := range [][]byte{nil, []byte(""), []byte("a"), []byte("a1"), []byte("zz"), {0xff, 0xff}} {
			if _, _, err := r.Get(k, 0); err != nil {
				return
			}
		}
		_ = r.Count()
		_, _ = r.SeqRange()
		_, _ = r.FirstKey(), r.MayContain([]byte("a"))
	})
}

// TestOpenTruncatedV3Footer pins the crash-truncation case as an
// ordinary regression test: Open must report ErrCorrupt, not panic.
func TestOpenTruncatedV3Footer(t *testing.T) {
	data := seedSST(t)[:len(seedSST(t))-8]
	path := filepath.Join(t.TempDir(), "trunc.sst")
	if err := os.WriteFile(path, data, 0644); err != nil {
		t.Fatal(err)
	}
	_, err := Open(path, nil, 0)
	if !errors.Is(err, core.ErrCorrupt) {
		t.Fatalf("want ErrCorrupt, got %v", err)
	}
}

// FuzzDecodeEntry fuzzes the per-entry block decoder directly: malformed
// block bytes must degrade to a miss, never a panic.
func FuzzDecodeEntry(f *testing.F) {
	f.Add([]byte(nil))
	f.Add([]byte{0x01, 0x02, 0x03})
	f.Fuzz(func(t *testing.T, b []byte) {
		e, n := decodeEntry(b, false)
		if n < 0 || n > len(b) {
			t.Fatalf("decodeEntry offset out of range: %d > %d", n, len(b))
		}
		_, _ = decodeGet(b, []byte("a"), 1, false)
		_ = e
	})
}
