// Package memtable implements the in-memory write buffer: a lock-free
// style skiplist keyed by (key asc, seq desc) with byte-size accounting.
package memtable

import (
	"math/rand"
	"sync"
	"sync/atomic"

	"gitlab.com/emperormk01/flint/internal/core"
)

const (
	maxLevel = 16
	branch   = 4 // p = 1/4
)

// Memtable is a skiplist of Entries.
type Memtable struct {
	rw       sync.RWMutex // guards head and all node lists
	head     *node
	size     atomic.Int64 // approx bytes of keys+values
	count    atomic.Int64
	rng      *rand.Rand
	maxSeq   atomic.Uint64
}

type node struct {
	e     core.Entry
	next  []*node // next[i] at level i
}

// New returns an empty memtable.
func New() *Memtable {
	return &Memtable{
		head: &node{next: make([]*node, maxLevel)},
		rng:  rand.New(rand.NewSource(1)),
	}
}

// SizeBytes returns approximate memory footprint of buffered data.
func (m *Memtable) SizeBytes() int64 { return m.size.Load() }

// Len returns the number of entries (versions included).
func (m *Memtable) Len() int64 { return m.count.Load() }

// MaxSeq returns the highest sequence number written here.
func (m *Memtable) MaxSeq() uint64 { return m.maxSeq.Load() }

// Put inserts an entry (deduplicates exact key+seq duplicates).
func (m *Memtable) Put(e core.Entry) {
	m.rw.Lock()
	defer m.rw.Unlock()
	level := 1
	for level < maxLevel && m.rng.Intn(branch) == 0 {
		level++
	}
	prev := make([]*node, maxLevel)
	cur := m.head
	for i := maxLevel - 1; i >= 0; i-- {
		for cur.next[i] != nil && core.Compare(cur.next[i].e, e) < 0 {
			cur = cur.next[i]
		}
		prev[i] = cur
	}
	if n := prev[0].next[0]; n != nil && core.Compare(n.e, e) == 0 {
		return // duplicate version
	}
	nn := &node{e: e, next: make([]*node, level)}
	for i := 0; i < level; i++ {
		nn.next[i] = prev[i].next[i]
		prev[i].next[i] = nn
	}
	m.size.Add(int64(len(e.Key) + len(e.Value) + 16))
	m.count.Add(1)
	if e.Seq > m.maxSeq.Load() {
		m.maxSeq.Store(e.Seq)
	}
}

// Get returns the newest entry for key with seq <= at, and whether any
// version exists. A tombstone counts as found: callers use it to stop
// the level search (a delete shadows older versions on lower levels).
func (m *Memtable) Get(key []byte, at uint64) (core.Entry, bool) {
	m.rw.RLock()
	defer m.rw.RUnlock()
	probe := core.Entry{Key: key, Seq: at + 1} // sorts before all versions <= at
	cur := m.head
	for i := maxLevel - 1; i >= 0; i-- {
		for cur.next[i] != nil && core.Compare(cur.next[i].e, probe) < 0 {
			cur = cur.next[i]
		}
	}
	for n := cur.next[0]; n != nil; n = n.next[0] {
		if n.e.CompareKey(key) != 0 {
			return core.Entry{}, false
		}
		if n.e.Seq <= at {
			return n.e, true
		}
	}
	return core.Entry{}, false
}

// Iter returns a full iterator (all keys, all versions). Fresh
// iterators start BEFORE the first entry: call Next() first.
func (m *Memtable) Iter() *Iter {
	m.rw.RLock()
	defer m.rw.RUnlock()
	return &Iter{first: m.head.next[0]}
}

// IterAt returns an iterator over entries with key >= start and
// seq <= at. Fresh iterators start BEFORE the first entry.
func (m *Memtable) IterAt(start []byte, at uint64) *Iter {
	m.rw.RLock()
	defer m.rw.RUnlock()
	probe := core.Entry{Key: start, Seq: at + 1}
	cur := m.head
	for i := maxLevel - 1; i >= 0; i-- {
		for cur.next[i] != nil && core.Compare(cur.next[i].e, probe) < 0 {
			cur = cur.next[i]
		}
	}
	return &Iter{first: cur.next[0]}
}

// Iter walks the list. Nodes are never removed, so walking is safe
// under concurrent writes. Next()-first contract: a fresh iterator
// yields nothing until the first Next().
type Iter struct {
	first   *node
	cur     *node
	started bool
}

// Next advances; the first call positions at the first entry.
func (it *Iter) Next() bool {
	if !it.started {
		it.started = true
		it.cur = it.first
		return it.cur != nil
	}
	if it.cur == nil {
		return false
	}
	it.cur = it.cur.next[0]
	return it.cur != nil
}

// Valid reports whether there is a current entry.
func (it *Iter) Valid() bool { return it.started && it.cur != nil }

// Entry returns the current entry.
func (it *Iter) Entry() core.Entry { return it.cur.e }

// Err always returns nil (in-memory iteration cannot fail).
func (it *Iter) Err() error { return nil }

// Close releases the iterator.
func (it *Iter) Close() {}
