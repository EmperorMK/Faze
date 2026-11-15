package faze

import (
	"bytes"
	"context"
	"sort"
	"sync"

	"gitlab.com/emperormk01/faze/internal/core"
)

// Txn is an optimistic (OCC) transaction with snapshot isolation.
//
// Reads snapshot the database at the transaction's start sequence and are
// served from a local write buffer first. Commits validate every key the
// transaction read or wrote against a per-key last-commit table: if any
// of them moved since readSeq, Commit fails with ErrConflict and the
// caller may retry. Commits are serialized, so a committed batch is
// atomic in the WAL and visible at a single sequence number.
type Txn struct {
	db      *DB
	readSeq uint64
	writes  map[string]core.Entry // buffered writes (tombstones included)
	reads   map[string]struct{}   // read set
	mu      sync.Mutex
	done    bool
}

// NewTxn starts a transaction at the current visible sequence. The
// transaction registers its read point so compaction cannot garbage
// collect versions it may still read and the conflict table cannot
// forget commits it still needs to detect.
func (d *DB) NewTxn() *Txn {
	t := &Txn{
		db:      d,
		readSeq: d.visibleSeq.Load(),
		writes:  make(map[string]core.Entry),
		reads:   make(map[string]struct{}),
	}
	d.snapMu.Lock()
	d.snaps = append(d.snaps, t.readSeq)
	d.snapMu.Unlock()
	return t
}

// unregister removes the transaction's read point.
func (t *Txn) unregister() {
	t.db.snapMu.Lock()
	defer t.db.snapMu.Unlock()
	for i, s := range t.db.snaps {
		if s == t.readSeq {
			t.db.snaps = append(t.db.snaps[:i], t.db.snaps[i+1:]...)
			return
		}
	}
}

// buffer stages a write inside the transaction.
func (t *Txn) buffer(key, value []byte) {
	t.mu.Lock()
	defer t.mu.Unlock()
	e := core.Entry{Key: append([]byte(nil), key...), Value: append([]byte(nil), value...)}
	if len(value) == 0 {
		e.Kind = core.KindTomb
	} else {
		e.Kind = core.KindPut
	}
	t.writes[string(key)] = e
}

// Get reads a key with read-your-own-writes semantics.
func (t *Txn) Get(key []byte) ([]byte, error) {
	if t.db.closed.Load() {
		return nil, ErrClosed
	}
	t.mu.Lock()
	if e, ok := t.writes[string(key)]; ok {
		t.reads[string(key)] = struct{}{}
		t.mu.Unlock()
		if e.IsTomb() {
			return nil, ErrNotFound
		}
		return e.Value, nil
	}
	t.mu.Unlock()
	// The read routes through d.getEntry, the same walk plain Get uses:
	// memtable and immutable hits are derefVLog'd (a vlog-bound value
	// comes back as data, not a raw pointer), L0 files get their span
	// and bloom prechecks, L1+ uses the sorted level views, and errors
	// surface instead of being swallowed.
	e, found, err := t.db.getEntry(key, t.readSeq)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	t.reads[string(key)] = struct{}{}
	t.mu.Unlock()
	if !found || e.IsTomb() {
		return nil, ErrNotFound
	}
	return e.Value, nil
}

// Set stages a write.
func (t *Txn) Set(key, value []byte) { t.buffer(key, value) }

// Delete stages a tombstone.
func (t *Txn) Delete(key []byte) { t.buffer(key, nil) }

// Scan returns live entries in [start, end] merged with local writes.
func (t *Txn) Scan(start, end []byte) ([]core.Entry, error) {
	base, err := t.db.scanRange(context.Background(), start, end, t.readSeq)
	if err != nil {
		return nil, err
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	// base is sorted and the writes sort too, so a 2-way merge builds
	// the result directly instead of parking every row in a map.
	writes := make([]core.Entry, 0, len(t.writes))
	for k, e := range t.writes {
		if e.CompareKey([]byte(k)) != 0 {
			e.Key = []byte(k)
		}
		if start != nil && e.CompareKey(start) < 0 {
			continue
		}
		if end != nil && e.CompareKey(end) > 0 {
			continue
		}
		writes = append(writes, e)
	}
	sort.Slice(writes, func(i, j int) bool { return bytes.Compare(writes[i].Key, writes[j].Key) < 0 })
	out := make([]core.Entry, 0, len(base)+len(writes))
	i, j := 0, 0
	for i < len(base) || j < len(writes) {
		if j >= len(writes) {
			out = append(out, base[i])
			t.reads[string(base[i].Key)] = struct{}{}
			i++
			continue
		}
		if i < len(base) {
			switch bytes.Compare(base[i].Key, writes[j].Key) {
			case -1:
				out = append(out, base[i])
				t.reads[string(base[i].Key)] = struct{}{}
				i++
				continue
			case 0:
				// The transaction's own write shadows the base row;
				// the key was still read either way.
				t.reads[string(base[i].Key)] = struct{}{}
				i++
			}
		}
		e := writes[j]
		t.reads[string(e.Key)] = struct{}{}
		j++
		if !e.IsTomb() {
			out = append(out, e)
		}
	}
	return out, nil
}

// Commit validates the read/write sets and, if clean, writes the batch.
func (t *Txn) Commit() error {
	if t.db.closed.Load() {
		return ErrClosed
	}
	t.mu.Lock()
	if t.done {
		t.mu.Unlock()
		return ErrClosed
	}
	if len(t.writes) == 0 {
		t.done = true
		t.mu.Unlock()
		t.unregister()
		return nil // read-only
	}
	// Order writes deterministically.
	keys := make([]string, 0, len(t.writes))
	for k := range t.writes {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	entries := make([]core.Entry, 0, len(keys))
	for _, k := range keys {
		entries = append(entries, t.writes[k])
	}
	readSet := make([]string, 0, len(t.reads))
	for k := range t.reads {
		readSet = append(readSet, k)
	}
	t.mu.Unlock()

	// Commit critical section: validation, sequence assignment and the
	// conflicts-map claim, and nothing else. Everything after must run
	// outside this lock, or concurrent writers line up behind each
	// other's fsync and the WAL's group commit never sees two writers
	// at once.
	t.db.commitMu.Lock()
	// First-committer-wins validation: any key this txn read or wrote
	// that was committed by someone else after readSeq is a conflict.
	for _, k := range keys {
		if s, ok := t.db.conflicts[k]; ok && s > t.readSeq {
			t.db.commitMu.Unlock()
			return ErrConflict
		}
	}
	for _, k := range readSet {
		if s, ok := t.db.conflicts[k]; ok && s > t.readSeq {
			t.db.commitMu.Unlock()
			return ErrConflict
		}
	}
	seq := t.db.seq.Add(1)
	for i := range entries {
		entries[i].Seq = seq
	}
	// Claim the keys at this seq inside the critical section: a later
	// writer validating against the same keys must see this commit.
	// The claim is dropped below if the write itself fails, so a
	// failed commit never wedges the key.
	// Prune before claiming (see DB.Put): the generational drop keys
	// off conflictMaxSeq, which this commit is about to raise to seq.
	t.db.pruneConflicts()
	for _, e := range entries {
		t.db.conflicts[string(e.Key)] = seq
	}
	if seq > t.db.conflictMaxSeq {
		t.db.conflictMaxSeq = seq
	}
	t.db.applying.Add(1) // the apply (d.commit below) runs outside the lock; Recover waits for it
	t.db.commitMu.Unlock()

	// Apply outside the commit lock. d.commit waits for WAL durability,
	// and concurrent writers waiting together is exactly the group
	// commit the WAL's write queue exists to batch.
	if err := t.db.commit(entries, seq); err != nil {
		t.db.applying.Add(-1)
		t.db.commitMu.Lock()
		for _, e := range entries {
			if t.db.conflicts[string(e.Key)] == seq {
				delete(t.db.conflicts, string(e.Key))
			}
		}
		t.db.commitMu.Unlock()
		return err
	}
	t.db.applying.Add(-1)
	t.mu.Lock()
	t.done = true
	t.mu.Unlock()
	t.unregister()
	return nil
}

// Rollback discards the transaction.
func (t *Txn) Rollback() {
	t.mu.Lock()
	t.done = true
	t.writes = make(map[string]core.Entry)
	t.mu.Unlock()
	t.unregister()
}

// pruneConflicts drops conflict entries that can no longer matter: any
// future transaction reads at seq >= the oldest active snapshot, so a
// key last written at or before that seq can never conflict.
func (d *DB) pruneConflicts() {
	n := len(d.conflicts)
	if n == 0 {
		return
	}
	minSnap := d.minActiveSeq()
	if minSnap == 0 {
		return
	}
	if n > d.conflictPeak {
		d.conflictPeak = n
	}
	// Generational drop: every claim in the map was made at or before
	// conflictMaxSeq, so once minSnap passes it no active or future
	// reader can conflict on any of them. One allocation replaces the
	// whole scan, and the fresh map releases the old buckets (Go maps
	// never shrink on their own).
	if minSnap >= d.conflictMaxSeq {
		d.conflicts = make(map[string]uint64)
		d.conflictPeak = 0
		d.pruneMinSnap = minSnap
		d.pruneNextLen = 64
		return
	}
	// Otherwise prune only when something changed worth acting on:
	// minSnap advanced past the last pass, or the map has grown a
	// quarter past the last pass's size. A snapshot pinning minSnap
	// steady no longer turns every write into an O(n) scan.
	if minSnap <= d.pruneMinSnap && n < d.pruneNextLen {
		return
	}
	for k, s := range d.conflicts {
		if s <= minSnap {
			delete(d.conflicts, k)
		}
	}
	// Go maps never shrink buckets on delete; once the live set falls
	// to a quarter of the peak, rebuild so the buckets don't park at
	// the high-water mark.
	rem := len(d.conflicts)
	if rem == 0 || (d.conflictPeak > 256 && rem <= d.conflictPeak/4) {
		fresh := make(map[string]uint64, rem)
		for k, s := range d.conflicts {
			fresh[k] = s
		}
		d.conflicts = fresh
		d.conflictPeak = rem
	}
	d.pruneMinSnap = minSnap
	d.pruneNextLen = len(d.conflicts)/4 + 64
}
