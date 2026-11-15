package main

import (
	"bufio"
	"fmt"
	"io"
	"testing"

	faze "gitlab.com/emperormk01/faze"
)

// benchKeysDB opens a db seeded with 10000 keys ("key:000000"...).
func benchKeysDB(b *testing.B) *faze.DB {
	d, err := faze.Open(faze.Options{Dir: b.TempDir(), MemTableSize: 1 << 26})
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { d.Close() })
	for i := 0; i < 10000; i++ {
		key := []byte("key:" + fmt.Sprintf("%06d", i))
		if err := d.Put(key, []byte("v")); err != nil {
			b.Fatal(err)
		}
	}
	return d
}

func BenchmarkServerDBSize(b *testing.B) {
	s := &server{db: benchKeysDB(b)}
	for i := 0; i < b.N; i++ {
		n, err := s.keyCount()
		if err != nil {
			b.Fatal(err)
		}
		if n != 10000 {
			b.Fatalf("got %d keys, want 10000", n)
		}
	}
}

// BenchmarkServerScanPage100 answers SCAN cursor 0 COUNT 100 against a
// 10000-key keyspace: the streaming cost of one page from the start.
func BenchmarkServerScanPage100(b *testing.B) {
	s := &server{db: benchKeysDB(b)}
	bw := bufio.NewWriter(io.Discard)
	for i := 0; i < b.N; i++ {
		bw.Reset(io.Discard)
		if !s.scanReply(bw, "0", "*", 100) {
			b.Fatal("scanReply failed")
		}
		bw.Flush()
	}
}

func BenchmarkServerKeysAll(b *testing.B) {
	s := &server{db: benchKeysDB(b)}
	bw := bufio.NewWriter(io.Discard)
	for i := 0; i < b.N; i++ {
		bw.Reset(io.Discard)
		if !s.keysReply(bw, "*") {
			b.Fatal("keysReply failed")
		}
		bw.Flush()
	}
}
