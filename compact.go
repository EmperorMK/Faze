package faze

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/sst"
)

// runCompaction checks each level against its file-count trigger and
// compacts the first level that trips. L0 always overlaps, so an L0 run
// takes every L0 file; deeper levels compact one file at a time.
func (d *DB) runCompaction() {
	d.mu.RLock()
	l0 := len(d.levels[0])
	d.mu.RUnlock()
	if l0 >= d.opts.L0Trigger {
		d.compact(0, l0) // L0 files all overlap: merge every one of them
		return
	}
	for lv := 1; lv < d.opts.MaxLevel-1; lv++ {
		d.mu.RLock()
		n := len(d.levels[lv])
		d.mu.RUnlock()
		if n >= d.opts.LevelRatio {
			d.compact(lv, 1)
			return
		}
	}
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
	var err error
	for _, f := range srcFiles {
		r, e := d.reader(f)
		if e != nil {
			err = e
			return
		}
		readers = append(readers, r)
	}
	nextReaders, pickedNames, err := d.pickOverlapping(next, srcFiles)
	if err != nil {
		return
	}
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
	if err := d.saveManifestLocked(); err != nil {
		fmt.Fprintf(os.Stderr, "faze: compaction manifest: %v\n", err)
		return
	}
	if os.Getenv("FAZE_TRACE") != "" {
		fmt.Fprintf(os.Stderr, "TRACE levels now %v\n", d.levels)
	}
	// The file is unlinked; open readers keep serving data (Linux keeps
	// unlinked-but-open files readable), so we do not close them here.
	for f := range removed {
		if err := os.Remove(filepath.Join(d.opts.Dir, f)); err != nil && !os.IsNotExist(err) {
			fmt.Fprintf(os.Stderr, "faze: compaction: remove %s: %v\n", f, err)
		}
	}
	d.maybeCompact()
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
func (d *DB) pickOverlapping(next, srcFiles []string) ([]*sst.Reader, []string, error) {
	if len(next) == 0 {
		return nil, nil, nil
	}
	// Compute [minKey, maxKey] over the source files.
	var lo, hi []byte
	for _, f := range srcFiles {
		r, err := d.reader(f)
		if err != nil {
			return nil, nil, err
		}
		it := r.Iter()
		if it.Next() {
			k := it.Entry().Key
			if lo == nil || (core.Entry{Key: k}).CompareKey(lo) < 0 {
				lo = append([]byte(nil), k...)
			}
		}
		it.Close()
		last := r.LastKey()
		if hi == nil || (core.Entry{Key: last}).CompareKey(hi) > 0 {
			hi = append([]byte(nil), last...)
		}
	}
	var out []*sst.Reader
	var pickedNames []string
	for _, f := range next {
		r, err := d.reader(f)
		if err != nil {
			return nil, nil, err
		}
		first := r.Iter()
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
			pickedNames = append(pickedNames, f)
		}
	}
	return out, pickedNames, nil
}

// mergeInto merges readers into new files at the target level, applying
// MVCC garbage collection. Rule: a version is dropped when the next
// newer version of the same key is at or below the oldest active read
// point (no possible reader can see it); tombstones die at the bottom
// level, and everything older than a bottom-level tombstone dies with it.
func (d *DB) mergeInto(target int, readers []*sst.Reader, minSnap uint64, bottom bool) ([]string, error) {
	srcs := make([]*src, 0, len(readers))
	for i, r := range readers {
		srcs = append(srcs, &src{it: r.Iter(), rank: i})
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
				dropRest = true // tombstone at the bottom: key is gone
				continue
			}
		} else {
			// older version of the current key
			if dropRest || prevSeq <= minSnap {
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
