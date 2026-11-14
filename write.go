package faze

import (
	"bytes"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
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
	var ptrs []core.VLogPtr
	for _, e := range entries {
		if e.WriteTime == 0 {
			e.WriteTime = now // v4: stamp write time at commit
		}
		if e.Kind == core.KindTomb {
			d.tombCount.Add(1)
			d.tombBytes.Add(int64(len(e.Key) + len(e.Value)))
		}
		if e.Kind == core.KindPut && d.vlog != nil && int64(len(e.Value)) >= d.opts.ValueLogThreshold {
			// Separate the value: the bytes go to the value log
			// (written and synced) and the record carries a 16-byte
			// pointer. The caller's entry is left untouched, and the
			// memtable never holds the bytes.
			p, err := d.vlog.Append(e.Value)
			if err != nil {
				return fmt.Errorf("faze: vlog append: %w", err)
			}
			ne := e
			ne.Value = core.EncodeVPtr(p)
			ne.Kind = core.KindVPut
			ptrs = append(ptrs, p)
			rec.Entries = append(rec.Entries, ne)
			continue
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
	for _, p := range ptrs {
		if d.vlogLive == nil {
			d.vlogLive = make(map[uint32]int64)
		}
		d.vlogLive[p.FID] += int64(p.Len)
		d.memVlogRef += int64(p.Len)
	}
	var rotated bool
	var backlog int
	if d.mem.SizeBytes() >= d.opts.MemTableSize || d.memVlogRef >= d.opts.MemTableSize {
		// Rotate under the write lock: the full memtable becomes
		// immutable and a fresh one takes new writes. The vlog-ref
		// count rotates with it: those references now belong to the
		// immutable memtable awaiting flush, and a memtable holding
		// only pointers must still rotate on schedule so obsolete
		// values are reclaimed.
		d.imms = append([]*memtable.Memtable{d.mem}, d.imms...)
		d.mem = memtable.New()
		d.memVlogRef = 0
		rotated = true
		backlog = len(d.imms)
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
		// Flushes run on a background goroutine; the writer stalls
		// only when the flusher falls behind (backpressure), so Put
		// tail latency stays free of SST write + fsync + manifest
		// costs in the common case.
		if backlog >= flushBacklogLimit {
			d.flushOldest()
		} else {
			d.signalFlush()
		}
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
			// The skipped version still holds a value-log
			// reference; drop it or vlogLive pins the dead blob
			// (and its file) forever.
			d.dropVLogRefEntry(e)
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
	if d.vlog != nil {
		d.manifest.VlogLive = d.manifestVlogLive()
	}
	return writeManifest(d.opts.Dir, d.manifest, d.enc)
}

// manifestVlogLive copies the live reference counts into the manifest's
// decimal-keyed form. Callers hold d.mu (every manifest save does).
func (d *DB) manifestVlogLive() map[string]int64 {
	if d.vlogLive == nil {
		return nil
	}
	out := make(map[string]int64, len(d.vlogLive))
	for fid, live := range d.vlogLive {
		out[strconv.FormatUint(uint64(fid), 10)] = live
	}
	return out
}

// flushBacklogLimit is how many immutable memtables may sit unflushed
// before a rotating writer stops and flushes synchronously instead of
// handing the work to the background flusher.
const flushBacklogLimit = 2

// signalFlush nudges the background flusher. Non-blocking: the buffered
// channel coalesces signals that arrive while a flush is already
// running, and a flush drains every pending immutable memtable.
func (d *DB) signalFlush() {
	select {
	case d.flushCh <- struct{}{}:
	default:
	}
}

// flushLoop drains rotated memtables until Close.
func (d *DB) flushLoop() {
	defer d.flushWG.Done()
	for {
		select {
		case <-d.flushStop:
			return
		case <-d.flushCh:
			d.flushOldest()
			// A landed flush can push L0 past its trigger: the
			// writer's nudge fired before the flush existed, so
			// every flush rechecks compaction.
			d.maybeCompact()
		}
	}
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
