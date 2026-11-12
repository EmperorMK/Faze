package faze

import (
	"runtime/debug"
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/memtable"
	"gitlab.com/emperormk01/faze/internal/sst"
	"gitlab.com/emperormk01/faze/internal/wal"
)

// commit applies an already-validated batch: WAL, memtable, visibility.
// Called without commitMu: concurrent commits reach it together, which
// is what lets the WAL's write queue batch their fsyncs.
func (d *DB) commit(entries []core.Entry, seq uint64) error {
	rec := wal.Record{Seq: seq}
	now := time.Now().UnixNano()
	for _, e := range entries {
		if e.WriteTime == 0 {
			e.WriteTime = now // v4: stamp write time at commit
		}
		if e.Kind == core.KindTomb {
			d.tombCount.Add(1)
			d.tombBytes.Add(int64(len(e.Key) + len(e.Value)))
		}
		rec.Entries = append(rec.Entries, e)
	}
	if err := d.wal.Append(rec); err != nil {
		return fmt.Errorf("faze: wal append: %w", err)
	}
	d.mu.Lock()
	for _, e := range rec.Entries {
		d.mem.Put(e)
	}
	var rotated bool
	if d.mem.SizeBytes() >= d.opts.MemTableSize {
		// Rotate under the write lock: the full memtable becomes
		// immutable and a fresh one takes new writes.
		d.imms = append([]*memtable.Memtable{d.mem}, d.imms...)
		d.mem = memtable.New()
		rotated = true
	}
	d.mu.Unlock()
	// Publication is monotonic: with commits running concurrently a
	// later seq can finish before an earlier one, so the visible seq
	// only ever moves forward.
	for {
		cur := d.visibleSeq.Load()
		if seq <= cur {
			break
		}
		if d.visibleSeq.CompareAndSwap(cur, seq) {
			break
		}
	}
	if rotated {
		// Flush outside the write lock (this stalls writes briefly).
		d.flushOldest()
		d.maybeCompact()
	}
	return nil
}

// flushOldest writes the oldest immutable memtable to a new L0 SST.
// Called without d.mu held (it takes read locks internally); flushMu
// serializes flushes.
func (d *DB) flushOldest() {
	d.flushMu.Lock()
	defer d.flushMu.Unlock()
	for {
		d.mu.Lock()
		if len(d.imms) == 0 {
			d.mu.Unlock()
			return
		}
		oldest := d.imms[len(d.imms)-1]
		// An empty memtable (a read-only rotation, a backup drain)
		// writes nothing. Flushing one used to lay down a zero-entry
		// SST that sat in the manifest, counted toward the L0 trigger,
		// and forced compactions that reclaimed nothing.
		if oldest.Len() == 0 {
			d.imms = d.imms[:len(d.imms)-1]
			d.mu.Unlock()
			continue
		}
		name := d.nextFileID()
		d.mu.Unlock()

		if err := d.writeSST(name, oldest); err != nil {
			fmt.Fprintf(os.Stderr, "faze: flush %s: %v\n", name, err)
			return
		}
		d.mu.Lock()
		// drop it from imms (it was flushed)
		for i, m := range d.imms {
			if m == oldest {
				d.imms = append(d.imms[:i], d.imms[i+1:]...)
				break
			}
		}
		d.levels[0] = append([]string{name}, d.levels[0]...)
		if os.Getenv("FAZE_TRACE") != "" {
			fmt.Fprintf(os.Stderr, "TRACE flush name=%s immLen=%d\n", name, oldest.Len())
		}
		if err := d.saveManifestLocked(); err != nil {
			d.mu.Unlock()
			fmt.Fprintf(os.Stderr, "faze: manifest: %v\n", err)
			return
		}
		d.mu.Unlock()
		// Hand freed heap spans back to the OS once enough has flushed
		// since the last hand-back. The runtime parks freed memory for
		// reuse, so a workload of big values otherwise keeps resident
		// memory at its high-water mark.
		if d.returnMemory > 0 {
			d.flushedSince += oldest.SizeBytes()
			if d.flushedSince >= d.returnMemory {
				d.flushedSince = 0
				debug.FreeOSMemory()
			}
		}
		// WAL safe to empty once nothing is pending in memory.
		d.mu.Lock()
		pending := len(d.imms) > 0 || d.mem.SizeBytes() > 0
		maxSeq := d.mem.MaxSeq()
		d.mu.Unlock()
		if !pending {
			if err := d.wal.TruncateEmpty(); err != nil {
				fmt.Fprintf(os.Stderr, "faze: wal truncate: %v\n", err)
			}
		}
		_ = maxSeq
	}
}

// writeSST materializes a memtable into a level-0 SST file.
func (d *DB) writeSST(name string, m *memtable.Memtable) error {
	path := filepath.Join(d.opts.Dir, name)
	w, err := sst.NewWriter(path, d.opts.BlockSize, d.enc)
	if err != nil {
		return err
	}
	it := m.Iter()
	defer func() { it.Close() }()
	// The memtable keeps every version of an overwritten key, ordered
	// newest-first within a key (core.Compare). The SST writer wants
	// strictly increasing keys, so write only the first (newest)
	// version of each key; older versions die with the memtable.
	var prev []byte
	for it.Next() { // Next()-first contract: the first call yields entry 1
		e := it.Entry()
		if prev != nil && bytes.Equal(e.Key, prev) {
			continue
		}
		prev = append(prev[:0], e.Key...)
		w.Add(e)
	}
	if err := it.Err(); err != nil {
		return err
	}
	if err := w.Finish(); err != nil {
		return err
	}
	return syncDir(d.opts.Dir)
}

// saveManifestLocked persists the manifest. Caller holds d.mu.
func (d *DB) saveManifestLocked() error {
	// Publish live state into the manifest copy.
	d.manifest.Levels = d.levels
	d.manifest.NextFileID = d.fileID.Load()
	if s := d.visibleSeq.Load(); s > d.manifest.MaxSeq {
		d.manifest.MaxSeq = s
	}
	return writeManifest(d.opts.Dir, d.manifest, d.enc)
}

// maybeCompact nudges the background compaction worker.
func (d *DB) maybeCompact() {
	select {
	case d.compactCh <- struct{}{}:
	default:
	}
}

// compactionLoop runs until Close.
func (d *DB) compactionLoop() {
	defer d.compactWG.Done()
	for {
		select {
		case <-d.compactStop:
			return
		case <-d.compactCh:
			d.runCompaction()
		}
	}
}

// sortL0 orders L0 file names newest first (higher file id = newer).
func sortL0(files []string) {
	sort.Slice(files, func(i, j int) bool { return files[i] > files[j] })
}
