package faze

import (
	"container/heap"

	"gitlab.com/emperormk01/faze/internal/core"
)

// src wraps one iterator with a recency rank: rank 0 is the newest
// source (the live memtable), higher ranks are older storage. Used to
// break ties deterministically when merging.
type src struct {
	it   core.Iterator
	rank int
	cur  core.Entry
}

// mergeIter merges sources in (key asc, seq desc) order.
type mergeIter struct {
	srcs  []*src
	heapS []*src
	err   error
}

func newMergeIter(srcs []*src) *mergeIter {
	m := &mergeIter{srcs: srcs}
	for _, s := range srcs {
		if s.it.Next() { // Next()-first: materialize the first entry
			s.cur = s.it.Entry()
			m.heapS = append(m.heapS, s)
		} else if err := s.it.Err(); err != nil {
			m.err = err
		}
	}
	heap.Init(m)
	return m
}

func (m *mergeIter) Len() int { return len(m.heapS) }

func (m *mergeIter) Less(i, j int) bool {
	c := core.Compare(m.heapS[i].cur, m.heapS[j].cur)
	if c != 0 {
		return c < 0
	}
	return m.heapS[i].rank < m.heapS[j].rank
}
func (m *mergeIter) Swap(i, j int) { m.heapS[i], m.heapS[j] = m.heapS[j], m.heapS[i] }
func (m *mergeIter) Push(x any)    { m.heapS = append(m.heapS, x.(*src)) }
func (m *mergeIter) Pop() any {
	old := m.heapS
	n := len(old)
	x := old[n-1]
	m.heapS = old[:n-1]
	return x
}

// Next advances to the next entry across all sources.
func (m *mergeIter) Next() (core.Entry, bool) {
	if len(m.heapS) == 0 {
		return core.Entry{}, false
	}
	s := m.heapS[0]
	out := s.cur
	if s.it.Next() {
		s.cur = s.it.Entry()
		heap.Fix(m, 0)
	} else {
		if err := s.it.Err(); err != nil {
			m.err = err
		}
		heap.Pop(m)
	}
	return out, true
}

// Close closes every source.
func (m *mergeIter) Close() {
	for _, s := range m.srcs {
		s.it.Close()
	}
}
