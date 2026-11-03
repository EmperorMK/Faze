package faze

import (
	"fmt"
	"os"
	"testing"

	"gitlab.com/emperormk01/faze/internal/encrypt"
)

// Benchmarks quantifying the at-rest encryption overhead, plaintext
// against sealed. NoSync isolates the CPU cost of sealing/unsealing
// from the fdatasync floor; BenchmarkDurablePut keeps the sync on to
// show the sealed path against the real commit floor.

func encBenchDB(b *testing.B, enc, nosync bool) (*DB, string) {
	b.Helper()
	dir, err := os.MkdirTemp("", "fazebench")
	if err != nil {
		b.Fatal(err)
	}
	opts := Options{Dir: dir, MemTableSize: 4 << 20, NoSync: nosync}
	if enc {
		cfg, err := encrypt.NewConfig([]byte("bench key material"))
		if err != nil {
			b.Fatal(err)
		}
		opts.Encryption = cfg
	}
	d, err := Open(opts)
	if err != nil {
		b.Fatal(err)
	}
	return d, dir
}

func encBenchKey(i int) []byte { return []byte(fmt.Sprintf("user:%08d", i)) }
func encBenchVal() []byte      { return encBytesN(128) }

func encBytesN(n int) []byte {
	b := make([]byte, n)
	for i := range b {
		b[i] = byte('a' + i%26)
	}
	return b
}

func benchAll(b *testing.B, label string, sync bool) {
	for _, enc := range []bool{false, true} {
		name := label + "/plain"
		if enc {
			name = label + "/sealed"
		}
		b.Run(name, func(b *testing.B) {
			d, dir := encBenchDB(b, enc, !sync)
			defer func() { d.Close(); os.RemoveAll(dir) }()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err := d.Put(encBenchKey(i), encBenchVal()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

func BenchmarkDurablePut(b *testing.B)      { benchAll(b, "durable-put", true) }
func BenchmarkSealedPutNoSync(b *testing.B) { benchAll(b, "put-nosync", false) }

func benchLoad(b *testing.B, enc bool, n int) (*DB, string) {
	d, dir := encBenchDB(b, enc, true)
	val := encBenchVal()
	for i := 0; i < n; i++ {
		if err := d.Put(encBenchKey(i), val); err != nil {
			b.Fatal(err)
		}
	}
	return d, dir
}

func BenchmarkPointGet(b *testing.B) {
	const n = 20000
	for _, enc := range []bool{false, true} {
		name := "point-get/plain"
		if enc {
			name = "point-get/sealed"
		}
		b.Run(name, func(b *testing.B) {
			d, dir := benchLoad(b, enc, n)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := d.Get(encBenchKey(i % n)); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			d.Close()
			os.RemoveAll(dir)
		})
	}
}

func BenchmarkScan10k(b *testing.B) {
	const n = 20000
	for _, enc := range []bool{false, true} {
		name := "scan-10k/plain"
		if enc {
			name = "scan-10k/sealed"
		}
		b.Run(name, func(b *testing.B) {
			d, dir := benchLoad(b, enc, n)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := d.Scan(encBenchKey(0), encBenchKey(10000)); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			d.Close()
			os.RemoveAll(dir)
		})
	}
}
