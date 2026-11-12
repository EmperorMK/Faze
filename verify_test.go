package faze

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gitlab.com/emperormk01/faze/internal/sst"
)

// TestVerifyHealthy: a quiescent, healthy directory verifies clean.
func TestVerifyHealthy(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir, func(o *Options) { o.MemTableSize = 2048 })
	putN(t, d, 200)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	sts, err := Verify(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(sts) == 0 {
		t.Fatal("no files reported")
	}
	for _, st := range sts {
		if st.Err != nil {
			t.Fatalf("%s: %v", st.Name, st.Err)
		}
		if !st.OK {
			t.Fatalf("%s: not ok, no error either", st.Name)
		}
	}
}

// TestVerifyDetectsCorruptSST: a flipped byte in one table fails that
// file only, and the failure carries ErrCorrupt.
func TestVerifyDetectsCorruptSST(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir, func(o *Options) { o.MemTableSize = 2048 })
	putN(t, d, 200)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	victim := ""
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			victim = e.Name()
			break
		}
	}
	if victim == "" {
		t.Fatal("no sst to corrupt")
	}
	p := filepath.Join(dir, victim)
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	raw[len(raw)/2] ^= 0xFF
	if err := os.WriteFile(p, raw, 0644); err != nil {
		t.Fatal(err)
	}
	sts, err := Verify(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	failed := 0
	for _, st := range sts {
		if st.Name == victim {
			if st.Err == nil || !errors.Is(st.Err, ErrCorrupt) {
				t.Fatalf("victim %s: %v (want ErrCorrupt)", st.Name, st.Err)
			}
			failed++
		} else if st.Err != nil {
			t.Fatalf("collateral failure %s: %v", st.Name, st.Err)
		}
	}
	if failed != 1 {
		t.Fatalf("expected exactly 1 failed file, got %d", failed)
	}
}

// TestVerifyMissingManifestFile: a manifest-listed file that vanished
// is reported as a failure, not ignored.
func TestVerifyMissingManifestFile(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir, func(o *Options) { o.MemTableSize = 2048 })
	putN(t, d, 200)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			if err := os.Remove(filepath.Join(dir, e.Name())); err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	sts, err := Verify(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	missing := false
	for _, st := range sts {
		if st.Err != nil && strings.Contains(st.Err.Error(), "listed in manifest") {
			missing = true
		}
	}
	if !missing {
		t.Fatalf("missing file not reported: %+v", sts)
	}
}

// TestVerifyWALTailNote: garbage after the good prefix shows up as a
// wal note, not a failure.
func TestVerifyWALTailNote(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir)
	putN(t, d, 20)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	walPath := filepath.Join(dir, "wal.log")
	if err := os.WriteFile(walPath, append([]byte{0}, []byte("junk tail")...), 0644); err != nil {
		t.Fatal(err)
	}
	// append rather than clobber: read then append
	raw, _ := os.ReadFile(walPath)
	_ = raw
	f, err := os.OpenFile(walPath, os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte("junk tail"))
	f.Close()
	sts, err := Verify(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	found := false
	for _, st := range sts {
		if st.Kind == "wal" {
			if st.Err != nil {
				t.Fatalf("wal failed: %v", st.Err)
			}
			if !strings.Contains(st.Note, "corrupt tail") {
				t.Fatalf("wal note missing corrupt-tail notice: %q", st.Note)
			}
			found = true
		}
	}
	if !found {
		t.Fatal("wal not verified")
	}
}

// TestManifestFutureVersion: a manifest from a newer format is refused
// with ErrFormat, both by Open and by Verify.
func TestManifestFutureVersion(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir)
	if err := d.Put([]byte("a"), []byte("b")); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	m := []byte(`{"version":99,"next_file_id":1,"levels":[[]],"max_seq":1}`)
	if err := os.WriteFile(filepath.Join(dir, "MANIFEST"), m, 0644); err != nil {
		t.Fatal(err)
	}
	_, err := Open(Options{Dir: dir})
	if !errors.Is(err, ErrFormat) {
		t.Fatalf("open: %v (want ErrFormat)", err)
	}
	sts, err := Verify(dir, nil)
	if err != nil {
		t.Fatal(err)
	}
	for _, st := range sts {
		if st.Kind == "manifest" && st.Err == nil {
			t.Fatal("verify accepted a future manifest version")
		}
	}
}

// TestSSTFutureVersion: bumping a table's format version past this
// build's makes it unreadable with ErrFormat.
func TestSSTFutureVersion(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir, func(o *Options) { o.MemTableSize = 2048 })
	putN(t, d, 200)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
	ents, _ := os.ReadDir(dir)
	var p string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			p = filepath.Join(dir, e.Name())
			break
		}
	}
	raw, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	// footer is the last 80 bytes: magic[8], then version u64
	off := len(raw) - 80 + 8
	raw[off] = 0x63 // version 99, little-endian low byte
	if err := os.WriteFile(p, raw, 0644); err != nil {
		t.Fatal(err)
	}
	_, err = sst.Open(p, nil, 0)
	if !errors.Is(err, ErrFormat) {
		t.Fatalf("sst.Open: %v (want ErrFormat)", err)
	}
}

// TestScanContextCancel: a cancelled context stops the scan with the
// context error; a live one behaves like Scan.
func TestScanContextCancel(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir, func(o *Options) { o.MemTableSize = 2048 })
	putN(t, d, 500)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := d.ScanContext(ctx, nil, nil); err == nil {
		t.Fatal("cancelled scan returned no error")
	}
	ents, err := d.ScanContext(context.Background(), nil, nil)
	if err != nil {
		t.Fatalf("live ScanContext: %v", err)
	}
	if len(ents) != 500 {
		t.Fatalf("live ScanContext: %d entries, want 500", len(ents))
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}
}
