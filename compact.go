package faze

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/memtable"
	"gitlab.com/emperormk01/faze/internal/sst"
)

// runCompaction drains the compaction backlog: it keeps running level
// compactions, up to MaxCompactionPasses in a row, until no level trips
// its trigger. L0 always overlaps, so an L0 run takes every L0 file;
// deeper levels compact one file at a time. Without the drain a busy
// writer keeps L0 full forever: one nudge moved one level and the L0
// branch tripped again, so deeper levels never ran and tombstones
// stalled at the top.
func (d *DB) runCompaction() {
	for pass := 0; pass < d.opts.MaxCompactionPasses; pass++ {
		if !d.compactOne() {
			return
		}
	}
}

// compactOne runs at most one level compaction and reports whether it
// ran. It warns once per run when L0 is far past its trigger: the
// writer is outrunning compaction and the store will grow.
func (d *DB) compactOne() bool {
	d.mu.RLock()
	l0 := len(d.levels[0])
	d.mu.RUnlock()
	if l0 >= d.opts.L0Trigger {
		if l0 > 4*d.opts.L0Trigger {
			d.logf("WARN: l0 holds %d file(s), 4x the L0Trigger of %d; writes are outrunning compaction and tombstones will stall at the top", l0, d.opts.L0Trigger)
		}
		d.compact(0, l0) // L0 files all overlap: merge every one of them
		return true
	}
	for lv := 1; lv < d.opts.MaxLevel-1; lv++ {
		d.mu.RLock()
		n := len(d.levels[lv])
		d.mu.RUnlock()
		if n >= d.opts.LevelRatio {
			d.compact(lv, 1)
			return true
		}
	}
	return false
}

// compact merges `take` files from level `from` plus all overlapping
// files from `from+1` into fresh files at from+1, dropping shadowed
// versions and tombstones at the bottom level.
func (d *DB) compact(from, take int) {
	d.logf("compaction: merging %d file(s) from level %d", take, from)
	d.compactMu()
	defer d.compactUn()

	d.mu.RLock()
	srcFiles := append([]string(nil), d.levels[from]...)
	sort.Slice(srcFiles, func(i, j int) bool { return srcFiles[i] > srcFiles[j] })
	if len(srcFiles) > take {
		srcFiles = srcFiles[:take]
	}
	// Overlapping files at the next level.
	var next []string
	if from+1 < len(d.levels) {
		next = append([]string(nil), d.levels[from+1]...)
	}
	d.mu.RUnlock()

	readers := make([]*sst.Reader, 0, len(srcFiles)+len(next))
	var releases []*readerEntry
	defer func() { runReleases(releases) }()
	var err error
	for _, f := range srcFiles {
		r, release, e := d.reader(f)
		if e != nil {
			err = e
			return
		}
		releases = append(releases, release)
		readers = append(readers, r)
	}
	nextReaders, pickedNames, nextReleases, err := d.pickOverlapping(next, srcFiles)
	if err != nil {
		return
	}
	releases = append(releases, nextReleases...)
	readers = append(readers, nextReaders...)

	minSnap := d.minActiveSeq()
	bottom := from+1 >= d.opts.MaxLevel-1
	var outputs []string
	outputs, err = d.mergeInto(from+1, readers, minSnap, bottom)
	if err != nil {
		return
	}

	// Commit the level swap atomically.
	d.mu.Lock()
	defer d.mu.Unlock()
	if os.Getenv("FAZE_TRACE") != "" {
		fmt.Fprintf(os.Stderr, "TRACE compact from=%d src=%v next=%v outputs=%v\n", from, srcFiles, next, outputs)
	}
	removed := make(map[string]bool)
	for _, f := range srcFiles {
		removed[f] = true
	}
	// Recompute next-level removal from the names we selected.
	if from+1 < len(d.levels) {
		var kept []string
		for _, f := range d.levels[from+1] {
			if contains(pickedNames, f) {
				removed[f] = true
			} else {
				kept = append(kept, f)
			}
		}
		d.levels[from+1] = kept
	}
	var kept0 []string
	for _, f := range d.levels[from] {
		if !contains(srcFiles, f) {
			kept0 = append(kept0, f)
		}
	}
	d.levels[from] = kept0
	d.levels[from+1] = append(d.levels[from+1], outputs...)
	sort.Strings(d.levels[from+1])
	d.bumpLevelGen(from + 1)
	if from >= 1 {
		d.bumpLevelGen(from)
	}
	if err := d.saveManifestLocked(); err != nil {
		fmt.Fprintf(os.Stderr, "faze: compaction manifest: %v\n", err)
		return
	}
	if os.Getenv("FAZE_TRACE") != "" {
		fmt.Fprintf(os.Stderr, "TRACE levels now %v\n", d.levels)
	}
	// Retire the readers of the removed files: an mmap must not stay
	// resident after its file dies. A reader with no borrow out is
	// unmapped now; one still borrowed (an open iterator over it) is
	// unmapped by the borrower's release. The retired bit rides in the
	// top bit of refs, so the borrower's release stays lock-free.
	d.readerMu.Lock()
	var dead []*readerEntry
	for f := range removed {
		if e := d.readers[f]; e != nil {
			delete(d.readers, f)
			d.readerCount.Add(-1)
			if e.refs.Add(readerRetired) == readerRetired {
				dead = append(dead, e)
			}
		}
	}
	d.readerMu.Unlock()
	for _, e := range dead {
		e.closeIfRetired()
	}
	for f := range removed {
		if err := os.Remove(filepath.Join(d.opts.Dir, f)); err != nil && !os.IsNotExist(err) {
			fmt.Fprintf(os.Stderr, "faze: compaction: remove %s: %v\n", f, err)
		}
	}
	d.maybeCompact()
}

// CompactFull compacts every level down to the bottom (MaxLevel-1) in
// one call, so a store that grew while nothing swept it returns to a
// settled shape and bottom tombstones finally die. It drains the
// memtables first, so pending deletes join the pass. It is the manual
// big hammer: faze compact --full.
func (d *DB) CompactFull() {
	// Rotate and drain the memtables first, so pending writes and
	// tombstones join the pass (flushOldest alone only drains the
	// immutable ones; a live memtable keeps its contents).
	d.mu.Lock()
	d.imms = append([]*memtable.Memtable{d.mem}, d.imms...)
	d.mem = memtable.New()
	d.mu.Unlock()
	d.flushOldest()
	for from := 0; from < d.opts.MaxLevel-1; from++ {
		for {
			d.mu.RLock()
			n := len(d.levels[from])
			d.mu.RUnlock()
			if n == 0 {
				break
			}
			d.compact(from, n)
			d.mu.RLock()
			after := len(d.levels[from])
			d.mu.RUnlock()
			if after >= n {
				break // no progress: stop rather than spin
			}
		}
	}
}

func contains(list []string, s string) bool {
	for _, x := range list {
		if x == s {
			return true
		}
	}
	return false
}

// pickOverlapping selects next-level files whose key ranges overlap the
// source files'.
func (d *DB) pickOverlapping(next, srcFiles []string) ([]*sst.Reader, []string, []*readerEntry, error) {
	if len(next) == 0 {
		return nil, nil, nil, nil
	}
	// Compute [minKey, maxKey] over the source files.
	var lo, hi []byte
	for _, f := range srcFiles {
		r, release, err := d.reader(f)
		if err != nil {
			return nil, nil, nil, err
		}
		it := r.IterUncached() // one-key probe: keep the cache cold
		if it.Next() {
			k := it.Entry().Key
			if lo == nil || (core.Entry{Key: k}).CompareKey(lo) < 0 {
				lo = append([]byte(nil), k...)
			}
		}
		it.Close()
		last := r.LastKey()
		release.release()
		if hi == nil || (core.Entry{Key: last}).CompareKey(hi) > 0 {
			hi = append([]byte(nil), last...)
		}
	}
	var out []*sst.Reader
	var pickedNames []string
	var releases []*readerEntry
	for _, f := range next {
		r, release, err := d.reader(f)
		if err != nil {
			return nil, nil, nil, err
		}
		first := r.IterUncached() // one-key probe: keep the cache cold
		overlap := false
		if first.Next() {
			k := first.Entry().Key
			if (core.Entry{Key: k}).CompareKey(hi) <= 0 {
				last := r.LastKey()
				overlap = (core.Entry{Key: last}).CompareKey(lo) >= 0
			}
		}
		first.Close()
		if overlap {
			out = append(out, r)
			releases = append(releases, release)
			pickedNames = append(pickedNames, f)
		} else {
			release.release()
		}
	}
	return out, pickedNames, releases, nil
}

// mergeInto merges readers into new files at the target level, applying
// MVCC garbage collection. Rule: a version is dropped when the next
// newer version of the same key is at or below the oldest active read
// point (no possible reader can see it); tombstones die at the bottom
// level, and everything older than a bottom-level tombstone dies with it.
func (d *DB) mergeInto(target int, readers []*sst.Reader, minSnap uint64, bottom bool) ([]string, error) {
	srcs := make([]*src, 0, len(readers))
	for i, r := range readers {
		srcs = append(srcs, &src{it: r.IterUncached(), rank: i})
	}
	m := newMergeIter(srcs)
	defer m.Close()

	var outputs []string
	var w *sst.Writer
	var name string
	var bytes int64
	finish := func() error {
		if w == nil {
			return nil
		}
		err := w.Finish()
		w = nil
		if err == nil {
			outputs = append(outputs, name)
			err = syncDir(d.opts.Dir)
		}
		return err
	}
	var lastKey []byte
	haveLast := false
	dropRest := false
	prevSeq := uint64(0)
	now := time.Now().UnixNano()
	for {
		e, ok := m.Next()
		if !ok {
			break
		}
		if m.err != nil {
			return nil, m.err
		}
		if !haveLast || e.CompareKey(lastKey) != 0 {
			// new key group
			lastKey = append(lastKey[:0], e.Key...)
			haveLast = true
			dropRest = false
			prevSeq = e.Seq
			if bottom && e.IsTomb() {
				// Tombstone at the bottom: key is gone. Count it
				// reclaimed.
				d.tombCount.Add(-1)
				d.tombBytes.Add(-int64(len(e.Key) + len(e.Value)))
				d.dropVLogRefEntry(e)
				dropRest = true
				continue
			}
			if bottom && d.ageExpiredAt(e.Key, e.WriteTime, nil, now) {
				// Retention expiry at the bottom: nothing newer exists
				// for this key, so drop it and every older version. The
				// sweeper usually tombstones these first; this catches
				// the ones it has not reached yet.
				d.dropVLogRefEntry(e)
				dropRest = true
				continue
			}
		} else {
			// older version of the current key
			if dropRest || prevSeq <= minSnap {
				if e.IsTomb() {
					d.tombCount.Add(-1)
					d.tombBytes.Add(-int64(len(e.Key) + len(e.Value)))
				}
				d.dropVLogRefEntry(e)
				dropRest = true
				continue
			}
			prevSeq = e.Seq
		}
		if w == nil || bytes >= d.opts.SSTMaxSize {
			if err := finish(); err != nil {
				return nil, err
			}
			name = d.nextFileID()
			var err error
			w, err = sst.NewWriter(filepath.Join(d.opts.Dir, name), d.opts.BlockSize, d.enc)
			if err != nil {
				return nil, err
			}
			bytes = 0
		}
		w.Add(e)
		bytes += int64(len(e.Key) + len(e.Value) + 24)
	}
	if err := finish(); err != nil {
		return nil, err
	}
	return outputs, nil
}
