package memtable

import (
	"bytes"
	"fmt"
	"sync"
	"testing"
	"unsafe"

	"gitlab.com/emperormk01/faze/internal/core"
)

func TestArenaNodeSize(t *testing.T) {
	if s := unsafe.Sizeof(arenaNode{}); s > 48 {
		t.Fatalf("arenaNode is %d bytes, want <= 48", s)
	}
}

func TestArenaBasics(t *testing.T) {
	m := New()
	if m.SizeBytes() != 0 {
		t.Fatalf("empty memtable size %d, want 0", m.SizeBytes())
	}
	e := core.Entry{Key: []byte("a"), Value: []byte("1"), Seq: 1}
	m.Put(e)
	m.Put(e) // exact duplicate dropped
	if m.Len() != 1 {
		t.Fatalf("len %d, want 1", m.Len())
	}
	if m.MaxSeq() != 1 {
		t.Fatalf("maxSeq %d", m.MaxSeq())
	}
	m.Put(core.Entry{Key: []byte("a"), Value: []byte("2"), Seq: 3})
	got, ok := m.Get([]byte("a"), 3)
	if !ok || string(got.Value) != "2" {
		t.Fatalf("get at 3: %q ok=%v", got.Value, ok)
	}
	got, ok = m.Get([]byte("a"), 2) // seq 3 is invisible
	if !ok || string(got.Value) != "1" {
		t.Fatalf("get at 2: %q ok=%v", got.Value, ok)
	}
	if _, ok := m.Get([]byte("a"), 0); ok {
		t.Fatal("get at 0 should miss")
	}
	m.Put(core.Entry{Key: []byte("b"), Seq: 4, Kind: core.KindTomb})
	if e, ok := m.Get([]byte("b"), 4); !ok || !e.IsTomb() {
		t.Fatalf("tombstone: ok=%v kind=%d", ok, e.Kind)
	}
	m.Put(core.Entry{Key: []byte("c"), Value: []byte("x"), Seq: 7})
	m.Put(core.Entry{Key: []byte("c"), Value: []byte("y"), Seq: 9})
	var order []string
	for it := m.Iter(); it.Next(); {
		e := it.Entry()
		order = append(order, fmt.Sprintf("%s/%d", e.Key, e.Seq))
	}
	want := []string{"a/3", "a/1", "b/4", "c/9", "c/7"}
	if fmt.Sprint(order) != fmt.Sprint(want) {
		t.Fatalf("order %v, want %v", order, want)
	}
	var seen []string
	for it := m.IterAt([]byte("b"), 8); it.Next(); {
		e := it.Entry()
		seen = append(seen, fmt.Sprintf("%s/%d", e.Key, e.Seq))
	}
	// Parity with the old IterAt: the iterator itself does not filter
	// seq > at; the db merge layer does that (iterator.go). The seek
	// probe only positions the walk at the first node >= (start, at+1).
	wantAt := []string{"b/4", "c/9", "c/7"}
	if fmt.Sprint(seen) != fmt.Sprint(wantAt) {
		t.Fatalf("iterAt %v, want %v", seen, wantAt)
	}
}

func TestArenaSizeAccounting(t *testing.T) {
	m := New()
	m.Put(core.Entry{Key: []byte("hello"), Value: make([]byte, 100), Seq: 1})
	lo := int64(len("hello") + 100)
	hi := lo + int64(nodeFixed+4*(maxLevel-1))
	if s := m.SizeBytes(); s < lo || s > hi {
		t.Fatalf("size %d, want in [%d,%d]", s, lo, hi)
	}
}

func TestArenaViewsCapped(t *testing.T) {
	m := New()
	val := bytes.Repeat([]byte("v"), 128)
	m.Put(core.Entry{Key: []byte("k"), Value: val, Seq: 1})
	got, _ := m.Get([]byte("k"), 1)
	grown := append(got.Value, 'X', 'Y', 'Z') // cap==len: must reallocate
	if len(grown) != 131 {
		t.Fatalf("append length %d, want 131", len(grown))
	}
	again, _ := m.Get([]byte("k"), 1)
	if !bytes.Equal(again.Value, val) {
		t.Fatal("append on the returned view bled into arena bytes")
	}
}

func TestArenaLargeEntryDedicatedSlab(t *testing.T) {
	m := New()
	big := make([]byte, 200<<10)
	for i := range big {
		big[i] = byte(i)
	}
	m.Put(core.Entry{Key: []byte("big"), Value: big, Seq: 1})
	got, ok := m.Get([]byte("big"), 1)
	if !ok || !bytes.Equal(got.Value, big) {
		t.Fatal("large entry corrupt")
	}
}

// TestArenaConcurrent exercises the lock-free paths the way production
// does: writers splicing while a scanner walks level 0 unlocked and a
// getter races. Run under -race.
func TestArenaConcurrent(t *testing.T) {
	m := New()
	const writers = 8
	const per = 3000
	stop := make(chan struct{})
	var readers sync.WaitGroup
	readers.Add(1)
	go func() {
		defer readers.Done()
		it := m.Iter()
		for {
			select {
			case <-stop:
				return
			default:
			}
			if !it.Next() {
				it.Close()
				it = m.Iter()
				continue
			}
			_ = it.Entry()
		}
	}()
	readers.Add(1)
	go func() {
		defer readers.Done()
		probe := []byte("key-00000999")
		for {
			select {
			case <-stop:
				return
			default:
			}
			m.Get(probe, 1<<62)
		}
	}()
	var writersWg sync.WaitGroup
	for w := 0; w < writers; w++ {
		writersWg.Add(1)
		go func(w int) {
			defer writersWg.Done()
			for i := 0; i < per; i++ {
				m.Put(core.Entry{
					Key:   []byte(fmt.Sprintf("key-%09d", w*per+i)),
					Value: []byte(fmt.Sprintf("val-%d-%d", w, i)),
					Seq:   uint64(i + 1),
				})
			}
		}(w)
	}
	writersWg.Wait()
	close(stop)
	readers.Wait()
	if m.Len() != writers*per {
		t.Fatalf("len %d, want %d", m.Len(), writers*per)
	}
	if v, ok := m.Get([]byte("key-000000000"), 1<<62); !ok || string(v.Value) != "val-0-0" {
		t.Fatalf("key-0: %q ok=%v", v.Value, ok)
	}
}
