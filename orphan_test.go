package faze

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// TestOrphanSweepReclaimsUnreferencedTables: a killed flush or compaction
// leaves .sst files the manifest never lists; Open must reclaim them and
// keep every live file readable.
func TestOrphanSweepReclaimsUnreferencedTables(t *testing.T) {
	dir := t.TempDir()
	small := Options{MemTableSize: 1}
	d := openTest(t, dir, &small)
	if err := d.Put([]byte("k1"), []byte("v1")); err != nil {
		t.Fatal(err)
	}
	if err := d.Put([]byte("k2"), []byte("v2")); err != nil {
		t.Fatal(err)
	}
	d.Close()

	// The truncated output of a killed flush: right name shape, garbage
	// body, absent from the manifest.
	if err := os.WriteFile(filepath.Join(dir, "00009999.sst"), []byte("not a table"), 0o644); err != nil {
		t.Fatal(err)
	}
	// A retired table whose unlink was cut short: a real table copied to
	// a name the manifest does not reference.
	liveFiles, err := filepath.Glob(filepath.Join(dir, "*.sst"))
	if err != nil {
		t.Fatal(err)
	}
	if len(liveFiles) > 0 {
		b, err := os.ReadFile(liveFiles[0])
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "00009998.sst"), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}

	d2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()

	for _, name := range []string{"00009998.sst", "00009999.sst"} {
		if _, statErr := os.Stat(filepath.Join(dir, name)); !os.IsNotExist(statErr) {
			t.Fatalf("%s survived the orphan sweep", name)
		}
	}
	for _, kv := range [][2]string{{"k1", "v1"}, {"k2", "v2"}} {
		got, err := d2.Get([]byte(kv[0]))
		if err != nil || string(got) != kv[1] {
			t.Fatalf("live data lost for %s: got %q, err %v", kv[0], got, err)
		}
	}
	if _, err := os.Stat(filepath.Join(dir, "MANIFEST")); err != nil {
		t.Fatalf("manifest touched: %v", err)
	}
}

// TestOrphanSweepFoldsFileIDForward: an orphan can carry an id at or past
// NextFileID (the counter lived in RAM and died with the process). After
// the sweep, a fresh table must never reuse a name that was on disk.
func TestOrphanSweepFoldsFileIDForward(t *testing.T) {
	dir := t.TempDir()
	d := openTest(t, dir, nil)
	d.Close()

	if err := os.WriteFile(filepath.Join(dir, "00009999.sst"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	d2, err := Open(Options{Dir: dir})
	if err != nil {
		t.Fatal(err)
	}
	defer d2.Close()

	name := d2.nextFileID()
	id, err := strconv.ParseUint(strings.TrimSuffix(name, ".sst"), 10, 64)
	if err != nil {
		t.Fatal(err)
	}
	if id <= 9999 {
		t.Fatalf("next file id %d falls back into an orphan's name range", id)
	}
}
