package faze

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

// Audit item 2b: a compaction streams whole files, and every block it
// read used to land in the DB-wide block cache, evicting the hot
// working set. The database here streams several times the cache size
// per pass.

// compactBenchDB builds that database: 64 KiB memtables force many
// flushes, L0Trigger 2 keeps compaction busy, and the write set is
// about ten times the 1 MiB cache.
func compactBenchDB(b *testing.B, dir string, cacheBytes int64) *DB {
	b.Helper()
	d, err := Open(Options{
		Dir:             dir,
		MemTableSize:    64 << 10,
		L0Trigger:       2,
		LevelRatio:      4,
		BlockCacheBytes: cacheBytes,
	})
	if err != nil {
		b.Fatal(err)
	}
	val := strings.Repeat("x", 200)
	for i := 0; i < 40000; i++ {
		if err := d.Put([]byte(fmt.Sprintf("key%06d", i)), []byte(val)); err != nil {
			b.Fatal(err)
		}
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		d.mu.RLock()
		pending := len(d.imms)
		d.mu.RUnlock()
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			b.Fatal("flusher never drained")
		}
		time.Sleep(2 * time.Millisecond)
	}
	return d
}

// BenchmarkCompactFull times one full compaction pass over a settled
// database. cacheMB reports how much of the 1 MiB block cache the pass
// left hot: the whole point of the bypass is that this stays near zero
// for cold blocks (was: the cache sits full).
func BenchmarkCompactFull(b *testing.B) {
	d := compactBenchDB(b, b.TempDir(), 1<<20)
	defer d.Close()
	b.ResetTimer()
	d.CompactFull()
	b.StopTimer()
	b.ReportMetric(float64(d.blockCache.Bytes())/1e6, "cacheMB")
}

func TestCompactDoesNotFloodBlockCache(t *testing.T) {
	d := openTest(t, t.TempDir(), &Options{
		MemTableSize:    64 << 10,
		L0Trigger:       2,
		LevelRatio:      4,
		BlockCacheBytes: 1 << 20,
	})
	defer d.Close()
	for i := 0; i < 40000; i++ {
		if err := d.Put([]byte(fmt.Sprintf("key%06d", i)), []byte(strings.Repeat("x", 200))); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(60 * time.Second)
	for {
		d.mu.RLock()
		pending := len(d.imms)
		d.mu.RUnlock()
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("flusher never drained")
		}
		time.Sleep(2 * time.Millisecond)
	}
	d.CompactFull()
	if used := d.blockCache.Bytes(); used > (1<<20)/10 {
		t.Fatalf("compaction flooded the block cache: %d of %d bytes hot", used, 1<<20)
	}
}
