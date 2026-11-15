package faze

import (
	"bytes"
	"sync/atomic"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/memtable"
)

// Iterator walks live entries in [start, end) in key order at a fixed
// read sequence, merging the memtables and every level into one stream
// and yielding only the newest version of each key. Tombstones are
// skipped: an Iterator sees live keys only, which is what range deletes
// and sweeps want. It keeps one SST block per source open rather than
// materializing the range, so walking a huge range costs bounded memory.
//
// The iterator pins its read sequence for its life (the same mechanism
// snapshots use), so compaction cannot garbage-collect versions under
// it; Close releases the pin. Decoded buffers are reused between Next
// calls, so copy anything you keep past the next step.
type Iterator struct {
	db  *DB
	m   *mergeIter
	at  uint64
	end []byte
	err error
	cur core.Entry
	// last is the newest key already resolved, so older versions of it
	// are skipped. Destroyed by Close.
	last []byte
	have bool

	// Overlay (Txn.Iterator): buffered writes win over storage.
	overlay   []core.Entry // live buffered puts, key-ordered
	ovIdx     int
	hide      map[string]struct{} // keys a buffered write shadows
	pend      *core.Entry         // eligible storage entry not yet yielded
	pendOwned bool                // pend's value is bytes the iterator allocated

	// keysOnly walks keys without materializing values: no value-log
	// dereference, no value copies. Entry()'s Value is nil in this
	// mode.
	keysOnly bool

	pinSeq uint64 // read point registered in db.snaps; released on Close
	pinned bool   // true whenever pinSeq was registered, even at seq 0

	// releases holds the SST reader entries this iterator borrows;
	// released once, at Close.
	releases []*readerEntry
}

// newIteratorAt assembles the merged source list at read sequence at.
// Storage sources are snapshotted under d.mu; the SST reader borrows
// they hand out stay valid until the iterator is closed, even if
// compaction retires their files in between (refcounted readers).
func (d *DB) newIteratorAt(start, end []byte, at uint64) *Iterator {
	it := &Iterator{db: d, at: at, end: end}
	d.mu.RLock()
	var rank int
	var srcs []*src
	addMem := func(m *memtable.Memtable) {
		srcs = append(srcs, &src{it: m.IterAt(start, at), rank: rank})
		rank++
	}
	addMem(d.mem)
	for i := len(d.imms) - 1; i >= 0; i-- {
		addMem(d.imms[i])
	}
	addSources := func(files []string) bool {
		for _, f := range files {
			r, release, err := d.reader(f)
			if err != nil {
				it.err = err
				return false
			}
			it.releases = append(it.releases, release)
			s, err := r.SeekGE(start, at)
			if err != nil {
				it.err = err
				return false
			}
			srcs = append(srcs, &src{it: s, rank: rank})
			rank++
		}
		return true
	}
	l0 := append([]string(nil), d.levels[0]...)
	sortL0(l0)
	if !addSources(l0) {
		d.mu.RUnlock()
		return it
	}
	for lv := 1; lv < len(d.levels); lv++ {
		names := append([]string(nil), d.levels[lv]...)
		files, sortedOK := d.sortedView(lv)
		if !sortedOK {
			names = append([]string(nil), d.levels[lv]...)
			files, sortedOK = d.sortedLevel(lv, names, atomic.LoadInt64(&d.sortedGen[lv]))
		}
		if sortedOK {
			lo, hi := spanWindow(files, start, end)
			names = make([]string, 0, hi-lo)
			for _, lf := range files[lo:hi] {
				names = append(names, lf.name)
			}
		}
		if !addSources(names) {
			d.mu.RUnlock()
			return it
		}
	}
	d.mu.RUnlock()
	it.m = newMergeIter(srcs)
	return it
}

// NewIterator walks live keys in [start, end) at the current visible
// sequence, newest version per key. A nil end is unbounded. Close it
// when done: it holds a read point that holds back compaction.
func (d *DB) NewIterator(start, end []byte) *Iterator {
	if d.closed.Load() {
		return &Iterator{err: ErrClosed}
	}
	at := d.visibleSeq.Load()
	it := d.newIteratorAt(start, end, at)
	if it.err == nil {
		d.snapMu.Lock()
		d.snaps = append(d.snaps, at)
		d.snapMu.Unlock()
		it.pinSeq = at
		it.pinned = true
	}
	return it
}

// NewKeyIterator walks live keys in [start, end) at the current
// visible sequence without materializing values: a keys-only pass
// never dereferences value-log pointers and never copies value bytes,
// so sweeping a large keyspace by key costs key-sized reads only.
// Entry()'s Value is nil in this mode. Close it when done: it holds a
// read point that holds back compaction.
func (d *DB) NewKeyIterator(start, end []byte) *Iterator {
	if d.closed.Load() {
		return &Iterator{err: ErrClosed}
	}
	at := d.visibleSeq.Load()
	it := d.newIteratorAt(start, end, at)
	it.keysOnly = true
	if it.err == nil {
		d.snapMu.Lock()
		d.snaps = append(d.snaps, at)
		d.snapMu.Unlock()
		it.pinSeq = at
		it.pinned = true
	}
	return it
}

// Iterator walks live keys in [start, end) at the transaction's read
// sequence, with the transaction's own writes overlaid: a buffered put
// replaces what storage holds, a buffered delete hides the key.
func (t *Txn) Iterator(start, end []byte) *Iterator {
	it := t.db.newIteratorAt(start, end, t.readSeq)
	if it.err == nil {
		t.db.snapMu.Lock()
		t.db.snaps = append(t.db.snaps, t.readSeq)
		t.db.snapMu.Unlock()
		it.pinSeq = t.readSeq
		it.pinned = true
	}
	t.mu.Lock()
	for k, e := range t.writes {
		kk := []byte(k)
		if start != nil && bytes.Compare(kk, start) < 0 {
			continue
		}
		if end != nil && bytes.Compare(kk, end) >= 0 {
			continue
		}
		if it.hide == nil {
			it.hide = make(map[string]struct{}, len(t.writes))
		}
		it.hide[k] = struct{}{}
		if !e.IsTomb() {
			ee := e
			if !bytes.Equal(ee.Key, kk) {
				ee.Key = append([]byte(nil), kk...)
			}
			it.overlay = append(it.overlay, ee)
		}
	}
	t.mu.Unlock()
	overlaySort(it.overlay)
	return it
}

// Next advances to the next live entry. Next()-first: a fresh iterator
// yields nothing until the first call. With a transaction overlay the
// storage stream and the buffered puts merge in key order.
func (it *Iterator) Next() bool {
	if it.err != nil || it.m == nil {
		return false
	}
	for {
		if it.pend == nil {
			it.fetch() // may exhaust storage; the overlay may still hold keys
		}
		if it.ovIdx < len(it.overlay) &&
			(it.pend == nil || bytes.Compare(it.overlay[it.ovIdx].Key, it.pend.Key) < 0) {
			it.yield(it.overlay[it.ovIdx], false)
			it.ovIdx++
			return true
		}
		if it.pend == nil {
			return false
		}
		it.yield(*it.pend, it.pendOwned)
		it.pend = nil
		return true
	}
}

// fetch pulls the next eligible entry from the merged storage stream.
func (it *Iterator) fetch() bool {
	for {
		e, ok := it.m.Next()
		if !ok {
			if it.m.err != nil {
				it.err = it.m.err
			}
			return false
		}
		if e.Seq > it.at {
			continue // too new for this read point
		}
		if it.have && e.CompareKey(it.last) == 0 {
			continue // older version of an already-resolved key
		}
		if it.end != nil && e.CompareKey(it.end) >= 0 {
			return false // past the range
		}
		if it.hide != nil {
			if _, hidden := it.hide[string(e.Key)]; hidden {
				continue // the transaction's own write decides this key
			}
		}
		if e.IsTomb() {
			// A tombstone resolves its key: mark it seen so the older
			// versions behind it are skipped too.
			it.last = append(it.last[:0], e.Key...)
			it.have = true
			continue
		}
		ee := e
		owned := false
		if ee.Kind == core.KindVPut && !it.keysOnly {
			de, derr := it.db.derefVLog(ee)
			if derr != nil {
				it.err = derr
				return false
			}
			ee = de
			owned = true // derefVLog returned bytes it just allocated
		}
		it.pend = &ee
		it.pendOwned = owned
		return true
	}
}

// yield parks the next entry in it.cur without copying: the iterator's
// contract says decoded buffers are reused between Next calls, so a
// caller copies whatever it keeps past the next step (every internal
// consumer does). Storage entries borrow their block's bytes, keys-only
// rows never materialize values, and an owned entry's value is bytes
// just read from the value log that nobody else writes.
func (it *Iterator) yield(e core.Entry, owned bool) {
	if it.keysOnly {
		e.Value = nil // keys-only pass: values are never materialized
	}
	it.cur = e
	it.last = append(it.last[:0], e.Key...)
	it.have = true
}

// Entry returns the current entry; valid only after a true Next.
func (it *Iterator) Entry() core.Entry { return it.cur }

// Err returns the first error the iteration hit.
func (it *Iterator) Err() error { return it.err }

// Close releases the read point. The iterator is unusable after.
func (it *Iterator) Close() {
	if it.m != nil {
		it.m.Close()
		it.m = nil
	}
	for _, e := range it.releases {
		e.release()
	}
	it.releases = nil
	if it.pinned && it.db != nil {
		seq := it.pinSeq
		it.pinSeq = 0
		it.db.snapMu.Lock()
		for i, s := range it.db.snaps {
			if s == seq {
				it.db.snaps = append(it.db.snaps[:i], it.db.snaps[i+1:]...)
				break
			}
		}
		it.db.snapMu.Unlock()
	}
}

// derefCopy owns what a read-path caller keeps: the key always (the
// reader borrow dies at return), the value only when it is inline
// bytes. A value-log pointer needs no copy: derefVLog replaces it
// with bytes freshly read from the log.
func derefCopy(e core.Entry) core.Entry {
	if e.Kind == core.KindVPut {
		c := e
		c.Key = append([]byte(nil), e.Key...)
		return c
	}
	return copyEntry(e)
}

// valueCopy owns what a value-only read keeps: Get discards the key,
// so only the value needs a private copy. A value-log pointer needs no
// copy: derefVLog replaces it with bytes freshly read from the log.
func valueCopy(e core.Entry) core.Entry {
	if e.Kind == core.KindVPut {
		return e
	}
	c := e
	c.Value = append([]byte(nil), e.Value...)
	return c
}

func copyEntry(e core.Entry) core.Entry {
	return core.Entry{
		Key:       append([]byte(nil), e.Key...),
		Value:     append([]byte(nil), e.Value...),
		Seq:       e.Seq,
		Kind:      e.Kind,
		WriteTime: e.WriteTime,
	}
}

// overlaySort orders buffered puts by key.
func overlaySort(es []core.Entry) {
	for i := 1; i < len(es); i++ {
		for j := i; j > 0 && core.Compare(es[j], es[j-1]) < 0; j-- {
			es[j], es[j-1] = es[j-1], es[j]
		}
	}
}
