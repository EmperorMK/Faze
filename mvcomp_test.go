package faze

import "testing"

// A compaction that must keep an older version of a key (a snapshot
// pins it) used to fail outright: the SST writer's order check compared
// every add against a zero-seq placeholder, so the kept older version
// (same key, lower seq) sorted "before" it and was rejected as out of
// order. Both versions must survive and compaction must progress.
func TestCompactionKeepsPinnedOldVersion(t *testing.T) {
	d := openTest(t, t.TempDir(), nil)
	defer d.Close()
	d.Put([]byte("k"), []byte("v1"))
	d.CompactFull() // v1 settles at the bottom level
	snap := d.NewSnapshot()
	defer snap.Release()
	d.Put([]byte("k"), []byte("v2"))
	d.CompactFull() // merges v2's L0 file into the bottom file holding v1
	if got := len(d.levels[0]); got != 0 {
		t.Fatalf("L0 still holds %d files after a full compaction", got)
	}
	v, err := snap.Get([]byte("k"))
	if err != nil || string(v) != "v1" {
		t.Fatalf("snapshot lost its version: %q %v", v, err)
	}
	v2, err := d.Get([]byte("k"))
	if err != nil || string(v2) != "v2" {
		t.Fatalf("live read wrong: %q %v", v2, err)
	}
}
