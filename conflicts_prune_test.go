package faze

import (
	"fmt"
	"runtime"
	"testing"
)

// The generational drop in pruneConflicts keys off conflictMaxSeq. If a
// commit bumps conflictMaxSeq to its own seq before pruning, that check is
// unreachable (minSnap can never pass a seq claimed this instant), so the
// map's buckets park at the high-water mark even after every claim in them
// is dead. This test pins the ordering: once the pinned claims die, the
// map's heap must actually be released.
func TestPruneConflictsReleasesMap(t *testing.T) {
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Claim many keys while a snapshot pins the prune floor: every claim
	// outlives the pass, so the map grows to n entries.
	snap := d.NewSnapshot()
	val := make([]byte, 16)
	const n = 500000
	for i := 0; i < n; i++ {
		if err := d.Put([]byte(fmt.Sprintf("key-%08d", i)), val); err != nil {
			t.Fatal(err)
		}
	}
	runtime.GC()
	var before runtime.MemStats
	runtime.ReadMemStats(&before)

	// Release the pin and commit once more: every claim is now dead. The
	// generational drop must rebuild the map (one small allocation), not
	// leave 500k empty buckets parked behind a single live claim.
	snap.Release()
	if err := d.Put([]byte("key-final"), val); err != nil {
		t.Fatal(err)
	}
	if got := len(d.conflicts); got != 1 {
		t.Fatalf("live claims after prune: got %d, want 1", got)
	}
	runtime.GC()
	runtime.GC()
	var after runtime.MemStats
	runtime.ReadMemStats(&after)

	freed := int64(before.HeapAlloc) - int64(after.HeapAlloc)
	if freed < 20<<20 {
		t.Fatalf("conflicts map heap not released: before=%d after=%d freed=%d (want >= %d)",
			before.HeapAlloc, after.HeapAlloc, freed, 20<<20)
	}
	t.Logf("freed %d bytes (%.1f MB) when the dead claims dropped", freed, float64(freed)/(1<<20))
}
