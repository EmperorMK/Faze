// Package memtable implements the in-memory write buffer: a lock-free
// style skiplist keyed by (key asc, seq desc) with byte-size accounting.
package memtable

import (
	"math/rand"
	"sync"
	"sync/atomic"

	"gitlab.com/emperormk01/faze/internal/core"
)

const (
	maxLevel = 16
	branch   = 4 // p = 1/4
)

// Memtable is a skiplist of Entries.
type Memtable struct {
	rw     sync.RWMutex // guards head and all node lists
	head   *node
	size   atomic.Int64 // approx bytes of keys+values
	count  atomic.Int64
	rng    *rand.Rand
	maxSeq atomic.Uint64

	// prevBuf is Put's descent scratch: writers are serialized by rw,
	// so one array serves every Put without a per-write allocation.
	prevBuf [maxLevel]*node
}

type node struct {
	e    core.Entry
	next []*node // next[i] at level i, i >= 1 (guarded by m.rw)

	// next0 is the level-0 link. It is stored atomically so a scan can
	// walk level 0 without holding m.rw while writers splice new nodes
	// in: nodes are never removed, and the release store of the link
	// orders the node's own fields, so a lock-free reader that acquires
	// the pointer sees a fully built node.
	next0 atomic.Pointer[node]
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
	// Writers are serialized by m.rw.Lock, so the scratch array is
	// safe to reuse: no per-write allocation for the descent path.
	prev := m.prevBuf[:]
	cur := m.head
	for i := maxLevel - 1; i >= 1; i-- {
		for cur.next[i] != nil && core.Compare(cur.next[i].e, e) < 0 {
			cur = cur.next[i]
		}
		prev[i] = cur
	}
	for {
		n0 := cur.next0.Load()
		if n0 == nil || core.Compare(n0.e, e) >= 0 {
			break
		}
		cur = n0
	}
	prev[0] = cur
	if n := prev[0].next0.Load(); n != nil && core.Compare(n.e, e) == 0 {
		return // duplicate version
	}
	// Three quarters of nodes draw level 1 (p = 1/branch), and a
	// level-1 node's next slice is never indexed: the level walks
	// follow next[i] only on nodes that live in a level-i chain, which
	// always have level > i, and a level-1 node lives only in the
	// next0 chain. Leave next nil for them.
	nn := &node{e: e}
	if level > 1 {
		nn.next = make([]*node, level)
	}
	old0 := prev[0].next0.Load()
	nn.next0.Store(old0)
	for i := 1; i < level; i++ {
		nn.next[i] = prev[i].next[i]
		prev[i].next[i] = nn
	}
	prev[0].next0.Store(nn)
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
	for i := maxLevel - 1; i >= 1; i-- {
		for cur.next[i] != nil && core.Compare(cur.next[i].e, probe) < 0 {
			cur = cur.next[i]
		}
	}
	for {
		n0 := cur.next0.Load()
		if n0 == nil || core.Compare(n0.e, probe) >= 0 {
			break
		}
		cur = n0
	}
	for n := cur.next0.Load(); n != nil; n = n.next0.Load() {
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
	return &Iter{first: m.head.next0.Load()}
}

// IterAt returns an iterator over entries with key >= start and
// seq <= at. Fresh iterators start BEFORE the first entry.
func (m *Memtable) IterAt(start []byte, at uint64) *Iter {
	m.rw.RLock()
	defer m.rw.RUnlock()
	probe := core.Entry{Key: start, Seq: at + 1}
	cur := m.head
	for i := maxLevel - 1; i >= 1; i-- {
		for cur.next[i] != nil && core.Compare(cur.next[i].e, probe) < 0 {
			cur = cur.next[i]
		}
	}
	for {
		n0 := cur.next0.Load()
		if n0 == nil || core.Compare(n0.e, probe) >= 0 {
			break
		}
		cur = n0
	}
	return &Iter{first: cur.next0.Load()}
}

// Iter walks the list without holding m.rw: level-0 links are atomic
// (see node.next0), so a scan stays safe while concurrent writers
// splice new nodes in. Nodes are never removed. Next()-first
// contract: a fresh iterator yields nothing until the first Next().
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
	it.cur = it.cur.next0.Load()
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
