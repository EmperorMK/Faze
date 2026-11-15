// Package memtable implements the in-memory write buffer: a lock-free
// style skiplist keyed by (key asc, seq desc) with byte-size accounting.
//
// The arena layout: entry bytes live in append-only []byte slabs and
// nodes in fixed-size blocks of flat structs addressed by uint32 ids.
// The bulk memory holds no Go pointers (noscan: no GC scan work, no
// per-entry heap objects). Lock-free readers walk level 0 through each
// node's atomic next0 id; the block and slab lists that resolve an id
// are published through atomic pointers before the node becomes
// reachable, so a reader that sees a link sees everything behind it.
package memtable

import (
	"bytes"
	"math/rand"
	"sync"
	"sync/atomic"

	"gitlab.com/emperormk01/faze/internal/core"
)

const (
	maxLevel = 16
	branch   = 4 // p = 1/4

	nilNode = ^uint32(0)

	headID = 0

	nodeBlockShift = 9
	nodeBlockSize  = 1 << nodeBlockShift // 512 nodes (~24 KiB, zero pointers)
	nodeBlockMask  = nodeBlockSize - 1

	firstSlabCap = 4 << 10  // the first data slab stays small
	slabCap      = 64 << 10 // steady-state data slabs

	// One arenaNode's footprint (the struct is 48 bytes: 2x8 + 6x4 +
	// 2x4 + u16 + 2 bytes, padded to 8) plus 4 bytes per tower level;
	// SizeBytes counts real arena consumption, not just payload.
	nodeFixed = 48
)

// arenaNode is one skiplist node: 48 bytes, no pointers. next0 is the
// level-0 link as a node id, stored atomically so a scan can walk level
// 0 while writers splice new nodes in: nodes are never removed, the
// release store of the link orders the node's own fields and its slab
// bytes, and the block/slab lists are published before the link, so a
// lock-free reader that acquires the id sees a fully built node.
type arenaNode struct {
	seq       uint64
	writeTime int64
	keyOff    uint32
	keyLen    uint32
	valOff    uint32
	valLen    uint32
	next0     atomic.Uint32
	towerOff  uint32 // index into m.tower for levels 1..height-1
	slabIdx   uint32
	kind      byte
	height    byte
}

// slab is one append-only byte arena. Allocated once, never resized:
// entry views into it stay valid for the memtable's lifetime.
type slab struct {
	data []byte
	used uint32
}

// nodeBlock holds nodeBlockSize arena nodes under one allocation.
type nodeBlock struct {
	nodes [nodeBlockSize]arenaNode
}

// Memtable is a skiplist of Entries.
type Memtable struct {
	rw     sync.RWMutex // guards head, tower, and all node splicing
	size   atomic.Int64 // actual arena bytes consumed by buffered data
	count  atomic.Int64
	rng    *rand.Rand
	maxSeq atomic.Uint64

	// Append-only stores. The lists are read by lock-free iterators,
	// so each append copies the list and publishes it through an
	// atomic pointer: a reader that follows next0 to a node sees a
	// list that already holds that node's block and data slab.
	blocks atomic.Pointer[[]*nodeBlock]
	slabs  atomic.Pointer[[]*slab]

	// Tower links for levels >= 1, indexed by node.towerOff+level-1.
	// Only readers holding rw.RLock and writers holding rw.Lock touch
	// the slice (the lock-free iterator never reads it), so plain
	// append suffices even when it reallocates.
	tower []uint32

	nNodes  uint32           // next free node id (writers serialized by rw)
	prevBuf [maxLevel]uint32 // Put's descent scratch (writers serialized)
}

// New returns an empty memtable. The head node is id 0; no data slab
// exists until the first Put, so an empty memtable stays compact.
func New() *Memtable {
	m := &Memtable{rng: rand.New(rand.NewSource(1))}
	blocks := make([]*nodeBlock, 1, 8)
	blocks[0] = new(nodeBlock)
	m.blocks.Store(&blocks)
	slabs := make([]*slab, 0, 8)
	m.slabs.Store(&slabs)
	head := &blocks[0].nodes[headID]
	head.height = maxLevel
	head.next0.Store(nilNode)
	head.towerOff = m.towerAppend(nilNode, maxLevel-1)
	m.nNodes = 1 // id 0 is the head
	return m
}

// SizeBytes returns the arena bytes actually consumed by buffered
// data: nodes, tower links, and payload. Small memtables stay compact
// because slab capacity is not counted, only used bytes.
func (m *Memtable) SizeBytes() int64 { return m.size.Load() }

// Len returns the number of entries (versions included).
func (m *Memtable) Len() int64 { return m.count.Load() }

// MaxSeq returns the highest sequence number written here.
func (m *Memtable) MaxSeq() uint64 { return m.maxSeq.Load() }

// towerAppend reserves n tower slots filled with v and returns the
// first slot's index. Writers are serialized by rw.
func (m *Memtable) towerAppend(v uint32, n int) uint32 {
	off := uint32(len(m.tower))
	for i := 0; i < n; i++ {
		m.tower = append(m.tower, v)
	}
	return off
}

// node resolves an id against a list snapshot.
func node(blocks []*nodeBlock, id uint32) *arenaNode {
	return &blocks[id>>nodeBlockShift].nodes[id&nodeBlockMask]
}

// link returns node id's next at level (>= 1) from the tower.
func link(m *Memtable, blocks []*nodeBlock, id uint32, level int) uint32 {
	return m.tower[node(blocks, id).towerOff+uint32(level-1)]
}

// key returns node id's key bytes from the slab list.
func keyOf(slabs []*slab, nd *arenaNode) []byte {
	s := slabs[nd.slabIdx]
	return s.data[nd.keyOff : nd.keyOff+nd.keyLen]
}

// cmp orders node id against (key, seq) the way core.Compare orders
// entries: key asc, seq desc. Allocates nothing.
func cmp(blocks []*nodeBlock, slabs []*slab, id uint32, k []byte, seq uint64) int {
	nd := node(blocks, id)
	if c := bytes.Compare(keyOf(slabs, nd), k); c != 0 {
		return c
	}
	if nd.seq > seq {
		return -1
	}
	if nd.seq < seq {
		return 1
	}
	return 0
}

// entry builds a view of node id's record. The 3-index slices cap at
// len so a caller's append cannot bleed into adjacent arena bytes.
func entry(blocks []*nodeBlock, slabs []*slab, id uint32) core.Entry {
	nd := node(blocks, id)
	e := core.Entry{Seq: nd.seq, Kind: nd.kind, WriteTime: nd.writeTime}
	if int(nd.slabIdx) < len(slabs) {
		s := slabs[nd.slabIdx]
		e.Key = s.data[nd.keyOff : nd.keyOff+nd.keyLen : nd.keyOff+nd.keyLen]
		e.Value = s.data[nd.valOff : nd.valOff+nd.valLen : nd.valOff+nd.valLen]
	}
	return e
}

// allocData reserves n bytes in the slab list, returning the slab
// index, offset, and the (possibly extended) list. Writers hold rw.
func (m *Memtable) allocData(slabs []*slab, n int) (uint32, uint32, []*slab) {
	if len(slabs) > 0 {
		last := slabs[len(slabs)-1]
		if room := int(uint32(len(last.data)) - last.used); room >= n {
			off := last.used
			last.used += uint32(n)
			return uint32(len(slabs) - 1), off, slabs
		}
	}
	cap := slabCap
	if len(slabs) == 0 {
		cap = firstSlabCap
	}
	if n > cap {
		cap = n // an oversized entry gets a dedicated slab
	}
	s := &slab{data: make([]byte, cap), used: uint32(n)}
	out := append(slabs, s)
	m.slabs.Store(&out)
	return uint32(len(out) - 1), 0, out
}

// allocBlock returns the block holding id, allocating and publishing a
// new one when id opens a fresh block. Writers hold rw.
func (m *Memtable) allocBlock(blocks []*nodeBlock, id uint32) ([]*nodeBlock, *arenaNode) {
	if int(id>>nodeBlockShift) >= len(blocks) {
		nb := new(nodeBlock)
		out := make([]*nodeBlock, len(blocks)+1)
		copy(out, blocks)
		out[len(blocks)] = nb
		m.blocks.Store(&out)
		blocks = out
	}
	return blocks, node(blocks, id)
}

// Put inserts an entry (deduplicates exact key+seq duplicates). The
// entry's key and value are copied into the arena; the caller may
// reuse both buffers as soon as Put returns.
func (m *Memtable) Put(e core.Entry) {
	m.rw.Lock()
	defer m.rw.Unlock()

	level := 1
	for level < maxLevel && m.rng.Intn(branch) == 0 {
		level++
	}
	// Writers are serialized by m.rw.Lock, so the scratch array and
	// the list snapshots are safe to reuse: no per-write allocation.
	blocks := *m.blocks.Load()
	slabs := *m.slabs.Load()
	prev := m.prevBuf[:]
	cur := uint32(headID)
	for i := maxLevel - 1; i >= 1; i-- {
		for {
			nx := link(m, blocks, cur, i)
			if nx == nilNode || cmp(blocks, slabs, nx, e.Key, e.Seq) >= 0 {
				break
			}
			cur = nx
		}
		prev[i] = cur
	}
	for {
		n0 := node(blocks, cur).next0.Load()
		if n0 == nilNode || cmp(blocks, slabs, n0, e.Key, e.Seq) >= 0 {
			break
		}
		cur = n0
	}
	prev[0] = cur
	if n := node(blocks, prev[0]).next0.Load(); n != nilNode && cmp(blocks, slabs, n, e.Key, e.Seq) == 0 {
		return // duplicate version
	}

	kl, vl := len(e.Key), len(e.Value)
	var sIdx, off uint32
	if kl+vl > 0 {
		var s *slab
		sIdx, off, slabs = m.allocData(slabs, kl+vl)
		s = slabs[sIdx]
		copy(s.data[off:], e.Key)
		copy(s.data[off+uint32(kl):], e.Value)
	}

	id := m.nNodes
	m.nNodes++
	blocks, nd := m.allocBlock(blocks, id)
	nd.seq = e.Seq
	nd.writeTime = e.WriteTime
	nd.kind = e.Kind
	nd.height = byte(level)
	nd.slabIdx = sIdx
	nd.keyOff = off
	nd.keyLen = uint32(kl)
	nd.valOff = off + uint32(kl)
	nd.valLen = uint32(vl)
	var to uint32
	if level > 1 {
		to = m.towerAppend(nilNode, level-1)
	}
	nd.towerOff = to
	// Everything the lock-free reader will touch is written before
	// the node becomes reachable: the node's fields and its own
	// links first, then the splice, then the release store of the
	// level-0 link.
	old0 := node(blocks, prev[0]).next0.Load()
	nd.next0.Store(old0)
	for i := 1; i < level; i++ {
		nx := link(m, blocks, prev[i], i)
		m.tower[to+uint32(i-1)] = nx
		m.tower[node(blocks, prev[i]).towerOff+uint32(i-1)] = id
	}
	node(blocks, prev[0]).next0.Store(id)

	m.size.Add(int64(nodeFixed + 4*(level-1) + kl + vl))
	m.count.Add(1)
	if e.Seq > m.maxSeq.Load() {
		m.maxSeq.Store(e.Seq)
	}
}

// Get returns the newest entry for key with seq <= at, and whether any
// version exists. A tombstone counts as found: callers use it to stop
// the level search (a delete shadows older versions on lower levels).
// The returned entry aliases memtable memory (as before): read it, do
// not mutate it.
func (m *Memtable) Get(key []byte, at uint64) (core.Entry, bool) {
	m.rw.RLock()
	defer m.rw.RUnlock()
	blocks := *m.blocks.Load()
	slabs := *m.slabs.Load()
	cur := uint32(headID)
	for i := maxLevel - 1; i >= 1; i-- {
		for {
			nx := link(m, blocks, cur, i)
			if nx == nilNode || cmp(blocks, slabs, nx, key, at+1) >= 0 {
				break
			}
			cur = nx
		}
	}
	for {
		n0 := node(blocks, cur).next0.Load()
		if n0 == nilNode || cmp(blocks, slabs, n0, key, at+1) >= 0 {
			break
		}
		cur = n0
	}
	for n := node(blocks, cur).next0.Load(); n != nilNode; n = node(blocks, n).next0.Load() {
		nd := node(blocks, n)
		if !bytes.Equal(keyOf(slabs, nd), key) {
			return core.Entry{}, false
		}
		if nd.seq <= at {
			return entry(blocks, slabs, n), true
		}
	}
	return core.Entry{}, false
}

// Iter returns a full iterator (all keys, all versions). Fresh
// iterators start BEFORE the first entry: call Next() first.
func (m *Memtable) Iter() *Iter {
	m.rw.RLock()
	defer m.rw.RUnlock()
	return &Iter{m: m, first: node(*m.blocks.Load(), headID).next0.Load()}
}

// IterAt returns an iterator over entries with key >= start and
// seq <= at. Fresh iterators start BEFORE the first entry.
func (m *Memtable) IterAt(start []byte, at uint64) *Iter {
	m.rw.RLock()
	defer m.rw.RUnlock()
	blocks := *m.blocks.Load()
	slabs := *m.slabs.Load()
	cur := uint32(headID)
	for i := maxLevel - 1; i >= 1; i-- {
		for {
			nx := link(m, blocks, cur, i)
			if nx == nilNode || cmp(blocks, slabs, nx, start, at+1) >= 0 {
				break
			}
			cur = nx
		}
	}
	for {
		n0 := node(blocks, cur).next0.Load()
		if n0 == nilNode || cmp(blocks, slabs, n0, start, at+1) >= 0 {
			break
		}
		cur = n0
	}
	return &Iter{m: m, first: node(blocks, cur).next0.Load()}
}

// Iter walks the list without holding m.rw: level-0 links are atomic
// node ids (see arenaNode.next0), so a scan stays safe while
// concurrent writers splice new nodes in. Nodes are never removed, and
// each Next/Entry re-loads the block and slab lists, so a scan that
// walks into freshly written nodes resolves their arena memory too.
// Next()-first contract: a fresh iterator yields nothing until the
// first Next().
type Iter struct {
	m       *Memtable
	first   uint32
	cur     uint32
	started bool
}

// Next advances; the first call positions at the first entry.
func (it *Iter) Next() bool {
	if !it.started {
		it.started = true
		it.cur = it.first
		return it.cur != nilNode
	}
	if it.cur == nilNode {
		return false
	}
	it.cur = node(*it.m.blocks.Load(), it.cur).next0.Load()
	return it.cur != nilNode
}

// Valid reports whether there is a current entry.
func (it *Iter) Valid() bool { return it.started && it.cur != nilNode }

// Entry returns the current entry.
func (it *Iter) Entry() core.Entry {
	return entry(*it.m.blocks.Load(), *it.m.slabs.Load(), it.cur)
}

// Err always returns nil (in-memory iteration cannot fail).
func (it *Iter) Err() error { return nil }

// Close releases the iterator.
func (it *Iter) Close() {}
