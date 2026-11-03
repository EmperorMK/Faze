package faze

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// The defined corruption policy, tested: the WAL replays as a clean
// prefix and its unreadable tail is truncated away; a corrupt table
// surfaces ErrCorrupt to the caller instead of a silent miss.

func openTestDB(t *testing.T, dir string, opts ...func(*Options)) *DB {
	t.Helper()
	o := Options{Dir: dir}
	for _, f := range opts {
		f(&o)
	}
	d, err := Open(o)
	if err != nil {
		t.Fatalf("open %s: %v", dir, err)
	}
	return d
}

func putN(t *testing.T, d *DB, n int) {
	t.Helper()
	for i := 0; i < n; i++ {
		if err := d.Put([]byte(fmt.Sprintf("k%03d", i)), []byte(fmt.Sprintf("v%03d", i))); err != nil {
			t.Fatalf("put %d: %v", i, err)
		}
	}
}

// TestWALTailGarbage: garbage appended after a clean close is dropped
// on reopen and the file is truncated back to the good prefix.
func TestWALTailGarbage(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir)
	putN(t, d, 20)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, "wal.log")
	good, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(walPath, append(append([]byte(nil), good...), []byte("garbage tail bytes")...), 0644); err != nil {
		t.Fatal(err)
	}
	d = openTestDB(t, dir)
	defer d.Close()
	for i := 0; i < 20; i++ {
		v, err := d.Get([]byte(fmt.Sprintf("k%03d", i)))
		if err != nil || string(v) != fmt.Sprintf("v%03d", i) {
			t.Fatalf("key %d after tail-garbage reopen: %q %v", i, v, err)
		}
	}
	if st, err := os.Stat(walPath); err != nil || st.Size() != int64(len(good)) {
		t.Fatalf("wal not truncated back to good prefix: size=%v err=%v want=%d", st, err, len(good))
	}
}

// TestWalMidCorruptionPrefix: a byte flip in the middle of the WAL
// loses everything from that point, keeps everything before it, and
// the recovered key set is a contiguous prefix (never a hole).
func TestWalMidCorruptionPrefix(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir)
	const n = 60
	putN(t, d, n)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, "wal.log")
	raw, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatal(err)
	}
	i := len(raw) * 2 / 3
	raw[i] ^= 0xFF
	if err := os.WriteFile(walPath, raw, 0644); err != nil {
		t.Fatal(err)
	}
	d = openTestDB(t, dir)
	defer d.Close()
	present := 0
	for k := 0; k < n; k++ {
		_, err := d.Get([]byte(fmt.Sprintf("k%03d", k)))
		switch {
		case err == nil:
			if present != k {
				t.Fatalf("hole in recovered state: key %d present after %d survivors", k, present)
			}
			present++
		case errors.Is(err, ErrNotFound):
		default:
			t.Fatalf("key %d: %v", k, err)
		}
	}
	if present == 0 || present == n {
		t.Fatalf("corruption test degenerate: %d/%d survivors", present, n)
	}
}

// TestSSTCorruptSurfacesErrCorrupt: a flipped byte inside a table makes
// reads fail loudly with ErrCorrupt, never a silent miss.
func TestSSTCorruptSurfacesErrCorrupt(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir, func(o *Options) { o.MemTableSize = 2048 })
	putN(t, d, 200)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	corrupted := 0
	for _, e := range ents {
		if !strings.HasSuffix(e.Name(), ".sst") {
			continue
		}
		p := filepath.Join(dir, e.Name())
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		raw[len(raw)/2] ^= 0xFF
		if err := os.WriteFile(p, raw, 0644); err != nil {
			t.Fatal(err)
		}
		corrupted++
	}
	if corrupted == 0 {
		t.Fatal("no sst files to corrupt; flush did not happen")
	}
	d = openTestDB(t, dir)
	defer d.Close()
	// A Get of a flushed key must either succeed or fail loudly.
	_, err = d.Get([]byte("k100"))
	if err != nil && !errors.Is(err, ErrCorrupt) {
		t.Fatalf("get on corrupt table: %v (want ErrCorrupt or a hit)", err)
	}
	// A full scan touches every block, so it must hit the corruption.
	_, err = d.Scan(nil, nil)
	if !errors.Is(err, ErrCorrupt) {
		t.Fatalf("scan on corrupt table: %v (want ErrCorrupt)", err)
	}
}

// TestClosedSemantics: after Close every operation returns ErrClosed
// instead of crashing, hanging or silently working.
func TestClosedSemantics(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir)
	if err := d.Put([]byte("a"), []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	if err := d.Put([]byte("a"), []byte("c")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Put after Close: %v", err)
	}
	if err := d.Delete([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Delete after Close: %v", err)
	}
	if _, err := d.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("Get after Close: %v", err)
	}
	if _, err := d.Scan(nil, nil); !errors.Is(err, ErrClosed) {
		t.Fatalf("Scan after Close: %v", err)
	}
	txn := d.NewTxn()
	if err := txn.Commit(); !errors.Is(err, ErrClosed) {
		t.Fatalf("Commit after Close: %v", err)
	}
	if _, err := txn.Get([]byte("a")); !errors.Is(err, ErrClosed) {
		t.Fatalf("txn Get after Close: %v", err)
	}
}
