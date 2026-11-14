package faze

import (
	"bytes"
	"os"
	"path/filepath"
	"sort"
	"time"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/sst"
)

// RetentionRule expires keys in a prefix range by age and/or caps how
// many keys the engine keeps inside that range. Rules are enforced two
// ways: a background sweeper runs every Options.RetentionInterval and
// tombstones anything a rule expired, and compaction drops age-expired
// versions as it merges, so the store reclaims even while no sweeper
// runs. Tombstoned keys then die at compaction like any other delete.
type RetentionRule struct {
	// Prefix is the exact byte prefix the rule covers. Empty means the
	// whole keyspace.
	Prefix []byte
	// MaxAge drops keys whose newest version is older than this. A key
	// with no recorded write time (pre-v4 files) is never age-expired.
	MaxAge time.Duration
	// KeepNewest keeps only the KeepNewest highest keys (lexicographic
	// order), which for group-keyed stores means the newest, and
	// tombstones the rest. Zero means no count cap.
	KeepNewest int
	// GroupFn narrows KeepNewest to a group: keys whose GroupFn result
	// matches share one cap, so N are kept per group. When GroupFn
	// returns a value, it must be a prefix of the key (group-keyed
	// stores: "sess\x00<id>" for a per-session cap). nil means one
	// group covering the whole prefix.
	GroupFn func(key []byte) []byte
}

// prefixEnd returns the smallest key greater than every key with the
// given prefix, or nil when the prefix covers the whole keyspace.
func prefixEnd(p []byte) []byte {
	end := append([]byte(nil), p...)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] < 0xff {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// retentionLoop is the sweeper goroutine: it applies every rule every
// RetentionInterval until Close stops it.
func (d *DB) retentionLoop() {
	defer d.sweepWG.Done()
	t := time.NewTicker(d.opts.RetentionInterval)
	defer t.Stop()
	for {
		select {
		case <-d.sweepStop:
			return
		case <-t.C:
			for i := range d.opts.Retention {
				if err := d.applyRetention(&d.opts.Retention[i]); err != nil {
					d.logf("retention: %v", err)
				}
			}
			if d.streamSeen.Load() {
				if err := d.streamSweep(); err != nil {
					d.logf("streams: %v", err)
				}
			}
			d.retryVlogDeletes()
			d.maybeCompact()
		}
	}
}

// applyRetention walks a rule's range and tombstones every key the rule
// expires: everything age-expired, and everything beyond the
// KeepNewest cap of its group (the highest keys win, so the oldest
// turns of a session go first).
func (d *DB) applyRetention(rule *RetentionRule) error {
	if rule.MaxAge <= 0 && rule.KeepNewest <= 0 {
		return nil
	}
	end := prefixEnd(rule.Prefix)
	now := time.Now().UnixNano()
	it := d.NewKeyIterator(rule.Prefix, end)
	defer it.Close()
	type kv struct {
		key []byte
	}
	var expired [][]byte
	var ranked []kv
	for it.Next() {
		e := it.Entry()
		if rule.MaxAge > 0 && e.WriteTime > 0 && now-e.WriteTime > rule.MaxAge.Nanoseconds() {
			expired = append(expired, append([]byte(nil), e.Key...))
			continue
		}
		if rule.KeepNewest > 0 {
			ranked = append(ranked, kv{key: append([]byte(nil), e.Key...)})
		}
	}
	if err := it.Err(); err != nil {
		return err
	}
	if rule.KeepNewest > 0 && rule.GroupFn != nil {
		// Keys arrive ascending; the highest N of a group are the last
		// N, so walk descending and keep a running count per group.
		sort.Slice(ranked, func(i, j int) bool {
			return bytes.Compare(ranked[i].key, ranked[j].key) > 0
		})
		counts := make(map[string]int, 16)
		for _, r := range ranked {
			g := string(rule.GroupFn(r.key))
			counts[g]++
			if counts[g] > rule.KeepNewest {
				expired = append(expired, r.key)
			}
		}
	} else if rule.KeepNewest > 0 {
		// No grouping: the cap applies to the whole prefix.
		sort.Slice(ranked, func(i, j int) bool {
			return bytes.Compare(ranked[i].key, ranked[j].key) > 0
		})
		for i := rule.KeepNewest; i < len(ranked); i++ {
			expired = append(expired, ranked[i].key)
		}
	}
	if len(expired) == 0 {
		return nil
	}
	n, err := d.deleteKeys(expired)
	d.logf("retention: prefix %q expired %d key(s), deleted %d", rule.Prefix, len(expired), n)
	return err
}

// DeleteRange tombstones every live key in [start, end) and returns how
// many it deleted. It commits once per MaxBatchEntries, so a large
// range is a series of bounded commits rather than one giant write.
// The call pins a read point for its walk, so concurrent commits do not
// change what it sees mid-range.
func (d *DB) DeleteRange(start, end []byte) (int, error) {
	if d.closed.Load() {
		return 0, ErrClosed
	}
	it := d.newIteratorAt(start, end, d.visibleSeq.Load())
	it.keysOnly = true // only the keys are tombstoned; values are never read
	d.snapMu.Lock()
	d.snaps = append(d.snaps, it.at)
	d.snapMu.Unlock()
	it.pinned = true // Close must remove it.at from d.snaps even at seq 0
	defer it.Close()
	n := 0
	var chunk [][]byte
	flush := func() error {
		if len(chunk) == 0 {
			return nil
		}
		t := d.NewTxn()
		for _, k := range chunk {
			t.buffer(k, nil)
		}
		if err := t.Commit(); err != nil {
			return err
		}
		n += len(chunk)
		chunk = chunk[:0]
		return nil
	}
	for it.Next() {
		chunk = append(chunk, append([]byte(nil), it.Entry().Key...))
		if len(chunk) >= d.opts.MaxBatchEntries {
			if err := flush(); err != nil {
				return n, err
			}
		}
	}
	if err := it.Err(); err != nil {
		return n, err
	}
	if err := flush(); err != nil {
		return n, err
	}
	d.maybeCompact()
	return n, nil
}

// DeleteRange stages a tombstone for every live key in [start, end)
// into the transaction; Commit applies them atomically. Use DB's
// DeleteRange for large ranges: this one materializes the whole range
// in the transaction.
func (t *Txn) DeleteRange(start, end []byte) {
	it := t.Iterator(start, end)
	defer it.Close()
	for it.Next() {
		t.buffer(it.Entry().Key, nil)
	}
}

// deleteKeys tombstones a set of keys in bounded commits.
func (d *DB) deleteKeys(keys [][]byte) (int, error) {
	n := 0
	for i := 0; i < len(keys); i += d.opts.MaxBatchEntries {
		hi := i + d.opts.MaxBatchEntries
		if hi > len(keys) {
			hi = len(keys)
		}
		t := d.NewTxn()
		for _, k := range keys[i:hi] {
			t.buffer(k, nil)
		}
		if err := t.Commit(); err != nil {
			return n, err
		}
		n += hi - i
	}
	if n > 0 {
		d.maybeCompact()
	}
	return n, nil
}

// dropEmptySSTs removes zero-entry SST files the flusher wrote from
// empty memtables. They hold no data, count toward the L0 trigger, and
// force compactions that reclaim nothing.
func (d *DB) dropEmptySSTs() {
	var removed []string
	orig := cloneLevels(d.levels)
	for lv, files := range d.levels {
		var kept []string
		for _, f := range files {
			r, err := sst.Open(filepath.Join(d.opts.Dir, f), d.enc, d.opts.ReaderCacheBytes)
			if err != nil {
				kept = append(kept, f) // unreadable: open() surfaces it elsewhere
				continue
			}
			empty := r.Count() == 0
			r.Close()
			if empty {
				removed = append(removed, f)
				continue
			}
			kept = append(kept, f)
		}
		d.levels[lv] = kept
		d.bumpLevelGen(lv)
	}
	if len(removed) == 0 {
		return
	}
	d.manifest.Levels = d.levels
	if err := writeManifest(d.opts.Dir, d.manifest, d.enc); err != nil {
		// Keep the manifest authoritative: restore the level lists and
		// leave the files alone; the next sweep will retry.
		d.levels = orig
		d.manifest.Levels = orig
		for lv := 1; lv < len(d.levels); lv++ {
			d.bumpLevelGen(lv)
		}
		d.logf("open: empty-sst cleanup: manifest: %v", err)
		return
	}
	for _, f := range removed {
		if err := os.Remove(filepath.Join(d.opts.Dir, f)); err != nil && !os.IsNotExist(err) {
			d.logf("open: empty-sst cleanup: unlink %s: %v", f, err)
		}
	}
	d.logf("open: removed %d empty sst file(s)", len(removed))
}

// ageExpired reports whether an entry's write time is past its rule's
// MaxAge. Entries without a recorded time (pre-v4 files) are never
// age-expired.
func (d *DB) ageExpired(e core.Entry, rule *RetentionRule, now int64) bool {
	return d.ageExpiredAt(e.Key, e.WriteTime, rule, now)
}

// ageExpiredAt is ageExpired for a bare key + write time, resolving the
// rule from the key.
func (d *DB) ageExpiredAt(key []byte, wt int64, rule *RetentionRule, now int64) bool {
	if wt <= 0 {
		return false
	}
	if rule == nil {
		rule = d.retentionRuleFor(key)
	}
	if rule == nil || rule.MaxAge <= 0 {
		return false
	}
	return now-wt > rule.MaxAge.Nanoseconds()
}

// retentionRuleFor returns the first rule covering the key, or nil.
func (d *DB) retentionRuleFor(key []byte) *RetentionRule {
	for i := range d.opts.Retention {
		if len(d.opts.Retention[i].Prefix) == 0 || bytes.HasPrefix(key, d.opts.Retention[i].Prefix) {
			return &d.opts.Retention[i]
		}
	}
	return nil
}

// compactionKeepNewest reports whether compaction should enforce a
// KeepNewest cap while merging, and whether grouping is applicable
// (GroupFn must return a prefix of the key for a group to be
// contiguous in key order; otherwise the sweeper handles the cap).
func (d *DB) compactionKeepNewest() (*RetentionRule, bool) {
	for i := range d.opts.Retention {
		r := &d.opts.Retention[i]
		if r.KeepNewest > 0 && r.GroupFn != nil {
			return r, true
		}
	}
	return nil, false
}

// groupKeyFor returns the compaction-time grouping key for a key, or
// nil when the key should not be group-buffered.
func (d *DB) groupKeyFor(key []byte, rule *RetentionRule) []byte {
	if rule == nil || rule.GroupFn == nil {
		return nil
	}
	g := rule.GroupFn(key)
	if len(g) == 0 || !bytes.HasPrefix(key, g) {
		return nil // not a prefix group; the sweeper handles the cap
	}
	return g
}

// groupExpiredKeys returns the set of keys to tombstone in a buffered
// compaction group: age-expired keys, and keys beyond the KeepNewest
// cap (the highest keys of the group survive; the rest are older).
func (d *DB) groupExpiredKeys(group []core.Entry, rule *RetentionRule, now int64) map[string]struct{} {
	if rule == nil {
		return nil
	}
	var expired map[string]struct{}
	add := func(k []byte) {
		if expired == nil {
			expired = make(map[string]struct{}, 8)
		}
		expired[string(k)] = struct{}{}
	}
	// distinct keys in merge order (key asc); the first entry of a run
	// is the key's newest version
	var distinct [][]byte
	seen := make(map[string]struct{}, len(group)/4+1)
	for _, e := range group {
		if _, ok := seen[string(e.Key)]; ok {
			continue
		}
		seen[string(e.Key)] = struct{}{}
		if d.ageExpired(e, rule, now) {
			add(e.Key)
		}
		distinct = append(distinct, e.Key)
	}
	if rule.KeepNewest > 0 {
		desc := append([][]byte(nil), distinct...)
		sort.Slice(desc, func(i, j int) bool {
			return bytes.Compare(desc[i], desc[j]) > 0
		})
		for i := rule.KeepNewest; i < len(desc); i++ {
			add(desc[i])
		}
	}
	return expired
}
