package faze

import (
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"
)

func benchDB(b *testing.B, opts Options) (*DB, func()) {
	dir, _ := os.MkdirTemp("", "fazebench")
	opts.Dir = dir
	d, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	return d, func() {
		d.Close()
		os.RemoveAll(dir)
	}
}

// BenchmarkPut measures the default: every commit waits for a
// write+fdatasync (group commit amortizes it across writers).
func BenchmarkPut(b *testing.B) {
	d, done := benchDB(b, Options{})
	defer done()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := []byte(fmt.Sprintf("k%07d", i))
		if err := d.Put(key, []byte("v")); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkPutNoSync drops durability waits: commits land in the async
// write queue, which batches them into shared write() calls.
func BenchmarkPutNoSync(b *testing.B) {
	d, done := benchDB(b, Options{NoSync: true})
	defer done()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := []byte(fmt.Sprintf("n%07d", i))
		if err := d.Put(key, []byte("v")); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkKeys(b *testing.B) {
	// NoSync: the 100k-key setup is write work only; the benchmark
	// measures the keyspace walk, which the WAL sync mode does not
	// touch.
	db, done := benchDB(b, Options{NoSync: true})
	defer done()
	for i := 0; i < 100000; i++ {
		key := []byte(fmt.Sprintf("key%06d", i))
		if err := db.Put(key, []byte("v")); err != nil {
			b.Fatal(err)
		}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		keys, err := db.Keys(nil, nil)
		if err != nil {
			b.Fatal(err)
		}
		if len(keys) != 100000 {
			b.Fatalf("got %d keys", len(keys))
		}
	}
}

func BenchmarkGet(b *testing.B) {
	// NoSync: the 100k-key setup is write work only; the benchmark
	// measures reads, which the WAL sync mode does not touch.
	d, done := benchDB(b, Options{NoSync: true})
	defer done()
	for i := 0; i < 100000; i++ {
		d.Put([]byte(fmt.Sprintf("k%07d", i)), []byte("v"))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := []byte(fmt.Sprintf("k%07d", i%100000))
		if v, err := d.Get(key); err != nil || len(v) == 0 {
			b.Fatal("missing")
		}
	}
}

func BenchmarkPutParallel(b *testing.B) {
	d, done := benchDB(b, Options{})
	defer done()
	// Keys come from a shared counter: two goroutines writing the same
	// key is a genuine OCC conflict, not a concurrency benchmark.
	var n int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := []byte(fmt.Sprintf("p%07d", atomic.AddInt64(&n, 1)))
			if err := d.Put(key, []byte("v")); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkPutParallelGroupCommit enables a group-commit window: durable
// writers arriving within the window share one fdatasync.
func BenchmarkPutParallelGroupCommit(b *testing.B) {
	d, done := benchDB(b, Options{GroupCommitDelay: 2 * time.Millisecond})
	defer done()
	var n int64
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			key := []byte(fmt.Sprintf("g%07d", atomic.AddInt64(&n, 1)))
			if err := d.Put(key, []byte("v")); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkHas(b *testing.B) {
	// NoSync: the 100k-key setup is write work only; the benchmark
	// measures existence checks, which the WAL sync mode does not
	// touch.
	d, done := benchDB(b, Options{NoSync: true})
	defer done()
	for i := 0; i < 100000; i++ {
		d.Put([]byte(fmt.Sprintf("k%07d", i)), []byte("v"))
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		key := []byte(fmt.Sprintf("k%07d", i%100000))
		if ok, err := d.Has(key); err != nil || !ok {
			b.Fatal("missing")
		}
	}
}
