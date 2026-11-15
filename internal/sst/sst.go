// Package sst implements on-disk sorted-string tables.
//
// File layout:
//
//	[data block 0][crc4][data block 1][crc4]...[index block][crc4][footer]
//
// Each data block holds a run of entries sorted by (key asc, seq desc).
// The index block maps every block to its last key, offset and size.
// The footer carries magic, version, counts and the index offset.
package sst

import (
	"bytes"
	"runtime"
	"sync/atomic"

	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"sort"
	"sync"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var magic = [8]byte{'F', 'L', 'I', 'N', 'T', 'S', 'S', 'T'}

const (
	version    = 4
	footerSize = 8 + 8*9 // magic + version/index/count/seqs/bloom/flags/enc-hdr offsets

	flagEncrypted = 1 << 0 // footer flags, field 8
)

// bloomBitsPerKey is the bloom filter size: ~1% false positives.
const bloomBitsPerKey = 10

// indexEntry locates one data block.
type indexEntry struct {
	lastKey []byte
	offset  int64
	size    uint32
}

// Writer builds a single SST file. Entries must be added in
// core.Compare order (key asc, seq desc).
type Writer struct {
	f         *os.File
	blockSize int
	buf       []byte
	outBuf    []byte // reused per flushed block: crc + length header + payload
	index     []indexEntry
	count     uint64
	minSeq    uint64
	maxSeq    uint64
	first     bool
	prevKey   []byte
	prevSeq   uint64
	hashes    []uint64 // one hash per distinct key, for the bloom filter
	firstKey  []byte
	offset    int64
	err       error
	fc        *encrypt.FileCipher // at-rest encryption; nil = plaintext file
}

// NewWriter opens path for writing. cfg enables at-rest encryption:
// the file gets its own random data key in an encryption header, and
// every block is sealed with AES-256-GCM, bound to its kind and offset.
func NewWriter(path string, blockSize int, cfg *encrypt.Config) (*Writer, error) {
	if blockSize <= 0 {
		blockSize = 4096
	}
	f, err := os.Create(path)
	if err != nil {
		return nil, err
	}
	w := &Writer{f: f, blockSize: blockSize, first: true, minSeq: ^uint64(0)}
	if cfg != nil {
		fc, hdr, err := cfg.NewFile(encrypt.ScopeSST)
		if err != nil {
			f.Close()
			return nil, err
		}
		if _, err := f.Write(hdr); err != nil {
			f.Close()
			return nil, err
		}
		w.fc = fc
		w.offset = int64(len(hdr))
	}
	return w, nil
}

// unclosedReaders counts Readers the garbage collector finalized
// without Close ever being called on them.
var unclosedReaders atomic.Int64

// UnclosedReaders reports how many Readers were finalized unclosed.
func UnclosedReaders() int64 { return unclosedReaders.Load() }

// Add appends one entry.
func (w *Writer) Add(e core.Entry) {
	if w.err != nil {
		return
	}
	if w.first {
		w.first = false
	} else if core.Compare(e, core.Entry{Key: w.prevKey, Seq: w.prevSeq}) < 0 {
		w.err = errors.New("sst: entries added out of order")
		return
	}
	// Big-value write-through: at or above sstStreamThreshold (and on
	// a plaintext file), stream the entry to disk as its own
	// single-entry block without parking it in the block buffer, so
	// neither the buffer nor a staging copy ever holds the whole
	// value. The crc is computed over the caller's bytes in place.
	// Encrypted files keep the buffered path: the cipher seals a
	// whole payload. The partial block flushes first, with prevKey
	// still naming its last entry.
	encLen := uvarintLen(uint64(len(e.Key))) + len(e.Key) + 1 + uvarintLen(e.Seq) + 8 +
		uvarintLen(uint64(len(e.Value))) + len(e.Value)
	if encLen >= sstStreamThreshold && w.fc == nil {
		if len(w.buf) > 0 {
			w.flushBlock(len(w.buf), w.prevKey)
			if w.err != nil {
				return
			}
		}
		newKey := w.first || !bytesEqual(w.prevKey, e.Key)
		w.prevKey = append(w.prevKey[:0], e.Key...)
		w.prevSeq = e.Seq
		if newKey {
			w.hashes = append(w.hashes, hashKey(e.Key))
			if w.firstKey == nil {
				w.firstKey = append([]byte(nil), e.Key...)
			}
		}
		var hdr []byte
		hdr = binary.AppendUvarint(hdr, uint64(len(e.Key)))
		hdr = append(hdr, e.Key...)
		hdr = append(hdr, e.Kind)
		hdr = binary.AppendUvarint(hdr, e.Seq)
		hdr = binary.LittleEndian.AppendUint64(hdr, uint64(e.WriteTime))
		hdr = binary.AppendUvarint(hdr, uint64(len(e.Value)))
		crc := crc32.Checksum(hdr, crcTable)
		crc = crc32.Update(crc, crcTable, e.Value)
		var out [8]byte
		binary.LittleEndian.PutUint32(out[0:4], crc)
		binary.LittleEndian.PutUint32(out[4:8], uint32(len(hdr)+len(e.Value)))
		total := 8 + len(hdr) + len(e.Value)
		if _, err := w.f.Write(out[:]); err != nil {
			w.err = err
			return
		}
		if _, err := w.f.Write(hdr); err != nil {
			w.err = err
			return
		}
		if _, err := w.f.Write(e.Value); err != nil {
			w.err = err
			return
		}
		blk := append([]byte(nil), e.Key...)
		w.index = append(w.index, indexEntry{lastKey: blk, offset: w.offset, size: uint32(total)})
		w.offset += int64(total)
		w.count++
		if e.Seq < w.minSeq {
			w.minSeq = e.Seq
		}
		if e.Seq > w.maxSeq {
			w.maxSeq = e.Seq
		}
		return
	}

	newKey := w.first || !bytesEqual(w.prevKey, e.Key)
	w.prevKey = append(w.prevKey[:0], e.Key...)
	w.prevSeq = e.Seq
	if newKey {
		w.hashes = append(w.hashes, hashKey(e.Key))
		if w.firstKey == nil {
			w.firstKey = append([]byte(nil), e.Key...)
		}
	}

	// Per-entry encoding: klen, key, kind, seq, vlen, value.
	start := len(w.buf)
	w.buf = binary.AppendUvarint(w.buf, uint64(len(e.Key)))
	w.buf = append(w.buf, e.Key...)
	w.buf = append(w.buf, e.Kind)
	w.buf = binary.AppendUvarint(w.buf, e.Seq)
	w.buf = binary.LittleEndian.AppendUint64(w.buf, uint64(e.WriteTime)) // v4: per-entry write time
	w.buf = binary.AppendUvarint(w.buf, uint64(len(e.Value)))
	w.buf = append(w.buf, e.Value...)

	w.count++
	if e.Seq < w.minSeq {
		w.minSeq = e.Seq
	}
	if e.Seq > w.maxSeq {
		w.maxSeq = e.Seq
	}
	if len(w.buf) >= w.blockSize {
		w.flushBlock(start, e.Key)
	}
}

// flushBlock writes the buffered block and records it in the index.
// lastKey is the key of the block's final entry.
func (w *Writer) flushBlock(lastEntryStart int, lastKey []byte) {
	_ = lastEntryStart
	payload := w.buf
	if w.fc != nil {
		payload = w.fc.Seal(payload, encrypt.BlockAAD(encrypt.BlockData, uint64(w.offset)))
	}
	w.outBuf = w.outBuf[:0]
	w.outBuf = binary.LittleEndian.AppendUint32(w.outBuf, crc32.Checksum(payload, crcTable))
	w.outBuf = binary.LittleEndian.AppendUint32(w.outBuf, uint32(len(payload)))
	w.outBuf = append(w.outBuf, payload...)
	if _, err := w.f.Write(w.outBuf); err != nil {
		w.err = err
		return
	}
	blk := make([]byte, len(lastKey))
	copy(blk, lastKey)
	w.index = append(w.index, indexEntry{lastKey: blk, offset: w.offset, size: uint32(len(w.outBuf))})
	w.offset += int64(len(w.outBuf))
	w.buf = w.buf[:0]
}

// Finish writes index + footer, syncs and closes the file.
func (w *Writer) Finish() error {
	if w.err != nil {
		w.f.Close()
		return w.err
	}
	// Flush any partial trailing block. The last entry added carries
	// the block's final key, which prevKey already holds: no need to
	// decode the buffer tail.
	if len(w.buf) > 0 {
		w.flushBlock(0, w.prevKey)
	}
	// Index block: count, then keys, then offset/size pairs.
	idx := binary.AppendUvarint(make([]byte, 0, 64*len(w.index)), uint64(len(w.index)))
	var offsets []byte
	for _, ie := range w.index {
		idx = binary.AppendUvarint(idx, uint64(len(ie.lastKey)))
		idx = append(idx, ie.lastKey...)
	}
	for _, ie := range w.index {
		offsets = binary.LittleEndian.AppendUint64(offsets, uint64(ie.offset))
		offsets = binary.LittleEndian.AppendUint32(offsets, ie.size)
	}
	idx = append(idx, offsets...)
	if w.fc != nil {
		idx = w.fc.Seal(idx, encrypt.BlockAAD(encrypt.BlockIndex, uint64(w.offset)))
	}
	idxOut := make([]byte, 0, len(idx)+8)
	idxOut = binary.LittleEndian.AppendUint32(idxOut, crc32.Checksum(idx, crcTable))
	idxOut = binary.LittleEndian.AppendUint32(idxOut, uint32(len(idx)))
	idxOut = append(idxOut, idx...)
	indexOffset := uint64(w.offset)
	if _, err := w.f.Write(idxOut); err != nil {
		w.f.Close()
		return err
	}
	w.offset += int64(len(idxOut))

	// Bloom filter over the file's distinct keys.
	var bloomOffset uint64
	var bloomLen uint64
	if len(w.hashes) > 0 {
		bloom := buildBloom(w.hashes)
		if w.fc != nil {
			bloom = w.fc.Seal(bloom, encrypt.BlockAAD(encrypt.BlockBloom, uint64(w.offset)))
		}
		bout := make([]byte, 0, len(bloom)+8)
		bout = binary.LittleEndian.AppendUint32(bout, crc32.Checksum(bloom, crcTable))
		bout = binary.LittleEndian.AppendUint32(bout, uint32(len(bloom)))
		bout = append(bout, bloom...)
		bloomOffset = uint64(w.offset)
		if _, err := w.f.Write(bout); err != nil {
			w.f.Close()
			return err
		}
		w.offset += int64(len(bout))
		bloomLen = uint64(len(bloom))
	}

	foot := make([]byte, 0, footerSize)
	foot = append(foot, magic[:]...)
	foot = binary.LittleEndian.AppendUint64(foot, version)
	foot = binary.LittleEndian.AppendUint64(foot, indexOffset)
	foot = binary.LittleEndian.AppendUint64(foot, w.count)
	foot = binary.LittleEndian.AppendUint64(foot, w.minSeq)
	foot = binary.LittleEndian.AppendUint64(foot, w.maxSeq)
	foot = binary.LittleEndian.AppendUint64(foot, bloomOffset)
	foot = binary.LittleEndian.AppendUint64(foot, bloomLen)
	var flags uint64
	if w.fc != nil {
		flags |= flagEncrypted
	}
	foot = binary.LittleEndian.AppendUint64(foot, flags)
	foot = binary.LittleEndian.AppendUint64(foot, 0) // encryption header offset: always the file's start
	if _, err := w.f.Write(foot); err != nil {
		w.f.Close()
		return err
	}
	if err := w.f.Sync(); err != nil {
		w.f.Close()
		return err
	}
	if err := w.f.Close(); err != nil {
		return err
	}
	return nil
}

// hashKey is FNV-1a over the key bytes.
// sstStreamThreshold is the encoded entry size at or above which the
// writer streams the entry straight to the file as its own block
// instead of buffering it. It matches the WAL's streaming threshold.
const sstStreamThreshold = 4 << 20

// uvarintLen returns the encoded width of a uvarint.
func uvarintLen(x uint64) int {
	var b [binary.MaxVarintLen64]byte
	return binary.PutUvarint(b[:], x)
}

func hashKey(key []byte) uint64 {
	const (
		offset64 = 14695981039346656037
		prime64  = 1099511628211
	)
	h := uint64(offset64)
	for _, c := range key {
		h ^= uint64(c)
		h *= prime64
	}
	return h
}

// buildBloom lays out a filter: [k][bits] with double hashing.
func buildBloom(hashes []uint64) []byte {
	n := len(hashes)
	bits := n * bloomBitsPerKey
	if bits < 64 {
		bits = 64
	}
	nbytes := (bits + 7) / 8
	f := make([]byte, nbytes)
	const k = 6
	for _, h := range hashes {
		h1, h2 := h, h*0x9E3779B97F4A7C15|1
		for i := 0; i < k; i++ {
			idx := (h1 + uint64(i)*h2) % uint64(len(f)*8)
			f[idx/8] |= 1 << (idx % 8)
		}
	}
	out := make([]byte, 0, nbytes+2)
	out = binary.AppendUvarint(out, k)
	out = append(out, f...)
	return out
}

func bytesEqual(a, b []byte) bool {
	return bytes.Equal(a, b)
}

// Reader reads one SST file. Index is memory-resident; blocks are read
// on demand with a tiny cache.
// blockCache is a per-reader cache of crc-verified data-block
// payloads. Blocks enter after one pread and serve later reads from
// memory, so a reader holds a bounded slice of its file instead of
// the whole thing (the whole-file mmap this replaced pinned every
// open file's full size in resident memory). Eviction is FIFO by
// offset; a block larger than the capacity is never cached. A
// returned slice stays valid even after eviction: the cache never
// reuses buffers, so an iterator holding a block keeps it alive.
type blockCache struct {
	mu     sync.Mutex
	blocks map[int64][]byte
	order  []int64
	total  int
	cap    int
}

// defaultReaderCache is the per-reader data-block cache size.
const defaultReaderCache = 4 << 20

func newBlockCache(cacheBytes int64) *blockCache {
	if cacheBytes <= 0 {
		cacheBytes = defaultReaderCache
	}
	return &blockCache{blocks: make(map[int64][]byte), cap: int(cacheBytes)}
}

func (c *blockCache) get(off int64) ([]byte, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	b, ok := c.blocks[off]
	return b, ok
}

func (c *blockCache) put(off int64, b []byte) {
	if len(b) > c.cap {
		return // too big to cache; read fresh next time
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.blocks[off]; ok {
		return
	}
	c.blocks[off] = b
	c.order = append(c.order, off)
	c.total += len(b)
	for c.total > c.cap && len(c.order) > 0 {
		oldest := c.order[0]
		c.order = c.order[1:]
		if blk, ok := c.blocks[oldest]; ok {
			c.total -= len(blk)
			delete(c.blocks, oldest)
		}
	}
}

type Reader struct {
	f            *os.File
	index        []indexEntry
	count        uint64
	minSeq       uint64
	maxSeq       uint64
	ver          uint64 // file format version (entries carry a write time at >= 4)
	mu           sync.Mutex
	maxSeqInFile uint64
	bloom        []byte // lazily loaded bloom payload (k byte + bits)
	bloomOff     int64
	bloomLen     uint64
	firstKey     []byte
	fc           *encrypt.FileCipher // at-rest decryption; nil = plaintext file
	cache        *blockCache         // bounded cache of crc-verified data blocks
	shared       *Cache              // DB-wide shared block cache (replaces the private one when set)
	fid          uint64              // file id keying this reader's blocks in the shared cache
	closed       bool                // set by Close; the finalizer counts misses
}

// Open opens an SST file for reading. cfg decrypts an encrypted file;
// a nil cfg on an encrypted file is refused (encrypt.ErrEncrypted).
// cacheBytes bounds the reader's data-block cache (0 = default,
// negative = no private cache; OpenShared supplies a shared one
// instead). A reader serves blocks by pread through that cache instead
// of mapping the whole file, so an open reader pins a few MB, not its
// file's size.
func Open(path string, cfg *encrypt.Config, cacheBytes int64) (*Reader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	size := st.Size()
	if size < 64 {
		f.Close()
		return nil, fmt.Errorf("sst: %s too small: %w", path, core.ErrCorrupt)
	}
	// Read the footer from the file tail. Legacy v1/v2 footers (64
	// bytes, 7 fields, no flags) are checked first: their magic sits
	// in the last 64 bytes, which for a v3 file is the footer's field
	// area and never matches the magic.
	if size < footerSize {
		f.Close()
		return nil, fmt.Errorf("sst: %s too small: %w", path, core.ErrCorrupt)
	}
	tail := make([]byte, footerSize)
	if _, err := f.ReadAt(tail, size-int64(footerSize)); err != nil {
		f.Close()
		return nil, err
	}
	var foot []byte
	var ver uint64
	legacy := true
	lf := tail[footerSize-64:]
	for i := 0; i < 8; i++ {
		if lf[i] != magic[i] {
			legacy = false
			break
		}
	}
	if legacy {
		foot = lf
		ver = binary.LittleEndian.Uint64(foot[8:16])
		if ver >= 3 {
			// A v3 footer is footerSize bytes with its magic at
			// size-footerSize, so magic at size-64 cannot be a legacy
			// v1/v2 footer: it is a v3 file truncated inside its own
			// footer. The fields below would read past the 64-byte
			// slice and panic.
			f.Close()
			return nil, fmt.Errorf("sst: %s truncated footer: %w", path, core.ErrCorrupt)
		}
		if ver > uint64(version) {
			f.Close()
			return nil, fmt.Errorf("sst: %s format version %d is newer than this build (%d): %w", path, ver, version, core.ErrFormat)
		}
		if ver == 0 {
			f.Close()
			return nil, fmt.Errorf("sst: %s bad format version: %w", path, core.ErrCorrupt)
		}
	} else {
		foot = tail
		for i := 0; i < 8; i++ {
			if foot[i] != magic[i] {
				f.Close()
				return nil, fmt.Errorf("sst: %s bad magic: %w", path, core.ErrCorrupt)
			}
		}
		ver = binary.LittleEndian.Uint64(foot[8:16])
		if ver > uint64(version) {
			f.Close()
			return nil, fmt.Errorf("sst: %s format version %d is newer than this build (%d): %w", path, ver, version, core.ErrFormat)
		}
		if ver == 0 {
			f.Close()
			return nil, fmt.Errorf("sst: %s bad format version: %w", path, core.ErrCorrupt)
		}
	}
	indexOffset := binary.LittleEndian.Uint64(foot[16:24])
	count := binary.LittleEndian.Uint64(foot[24:32])
	minSeq := binary.LittleEndian.Uint64(foot[32:40])
	maxSeq := binary.LittleEndian.Uint64(foot[40:48])
	var bloomOff int64
	var bloomLen uint64
	if ver >= 2 {
		bloomOff = int64(binary.LittleEndian.Uint64(foot[48:56]))
		bloomLen = binary.LittleEndian.Uint64(foot[56:64])
	}
	var fc *encrypt.FileCipher
	if ver >= 3 {
		flags := binary.LittleEndian.Uint64(foot[64:72])
		if flags&flagEncrypted != 0 {
			if cfg == nil {
				f.Close()
				return nil, fmt.Errorf("sst: %s: %w", path, encrypt.ErrEncrypted)
			}
			var prefix [16]byte
			if _, perr := f.ReadAt(prefix[:], 0); perr != nil {
				f.Close()
				return nil, perr
			}
			hl, herr := encrypt.HeaderLen(prefix[:])
			if herr != nil {
				f.Close()
				return nil, fmt.Errorf("sst: %s: %w", path, herr)
			}
			hdr := make([]byte, hl)
			if _, rerr := f.ReadAt(hdr, 0); rerr != nil {
				f.Close()
				return nil, rerr
			}
			if fc, err = cfg.OpenFile(hdr, encrypt.ScopeSST); err != nil {
				f.Close()
				return nil, fmt.Errorf("sst: %s: %w", path, err)
			}
		}
	}
	indexPayload, err := readChecksummed(f, int64(indexOffset), fc, encrypt.BlockIndex)
	if err != nil {
		f.Close()
		return nil, fmt.Errorf("sst: %s index: %w", path, err)
	}
	// decode index
	pos := 0
	count, n := binary.Uvarint(indexPayload[pos:])
	if n <= 0 {
		f.Close()
		return nil, fmt.Errorf("sst: %s bad index", path)
	}
	pos += n
	if count > uint64(len(indexPayload)) {
		f.Close()
		return nil, fmt.Errorf("sst: %s bad index", path)
	}
	// The index decodes in place: every block's last key stays a slice
	// of indexPayload, which the entries keep alive. One allocation
	// per open file instead of one per block.
	metas := make([]indexEntry, count)
	for i := uint64(0); i < count; i++ {
		kl, n := binary.Uvarint(indexPayload[pos:])
		if n <= 0 || pos+int(kl) > len(indexPayload) {
			f.Close()
			return nil, fmt.Errorf("sst: %s bad index", path)
		}
		pos += n
		metas[i].lastKey = indexPayload[pos : pos+int(kl)]
		pos += int(kl)
	}
	// offsets+sizes follow
	for i := range metas {
		if len(indexPayload)-pos < 12 {
			f.Close()
			return nil, fmt.Errorf("sst: %s short index tail", path)
		}
		metas[i].offset = int64(binary.LittleEndian.Uint64(indexPayload[pos:]))
		metas[i].size = binary.LittleEndian.Uint32(indexPayload[pos+8:])
		pos += 12
	}
	r := &Reader{f: f, index: metas, count: count, minSeq: minSeq, maxSeq: maxSeq, ver: ver,
		bloomOff: bloomOff, bloomLen: bloomLen, fc: fc}
	if cacheBytes >= 0 {
		r.cache = newBlockCache(cacheBytes)
	}
	// Diagnostic: a Reader finalized without Close means a leak.
	// Tooling counts these.
	runtime.SetFinalizer(r, func(r *Reader) {
		if !r.closed {
			unclosedReaders.Add(1)
		}
	})
	return r, nil
}

// OpenShared opens an SST reader that serves data blocks from a
// DB-wide shared Cache instead of a private per-reader cache. fid
// identifies the file in that cache's keys; callers pass each file's
// immutable id so blocks from different files never collide. A nil
// shared cache falls back to Open's private cache.
func OpenShared(path string, cfg *encrypt.Config, fid uint64, shared *Cache) (*Reader, error) {
	if shared == nil {
		return Open(path, cfg, 0)
	}
	r, err := Open(path, cfg, -1)
	if err != nil {
		return nil, err
	}
	r.shared = shared
	r.fid = fid
	return r, nil
}

// MayContain reports whether the file's bloom filter says the key may be
// present. Missing filter (old format) or filter error means "maybe".
func (r *Reader) MayContain(key []byte) bool {
	if r.bloomLen == 0 {
		return true
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.bloom == nil {
		p, err := readChecksummed(r.f, r.bloomOff, r.fc, encrypt.BlockBloom)
		if err != nil {
			r.bloomLen = 0
			return true
		}
		r.bloom = p
	}
	k := int(r.bloom[0])
	f := r.bloom[1:]
	if len(f)*8 == 0 || k <= 0 {
		return true
	}
	h := hashKey(key)
	h1, h2 := h, h*0x9E3779B97F4A7C15|1
	nbits := uint64(len(f)) * 8
	for i := 0; i < k; i++ {
		idx := (h1 + uint64(i)*h2) % nbits
		if f[idx/8]&(1<<(idx%8)) == 0 {
			return false
		}
	}
	return true
}

// FirstKey returns the file's smallest key (lazily decoded from block 0).
func (r *Reader) FirstKey() []byte {
	if r.firstKey != nil {
		return r.firstKey
	}
	if len(r.index) == 0 {
		return nil
	}
	b, err := r.Block(0)
	if err != nil {
		return nil
	}
	e, n := decodeEntry(b, r.ver >= 4)
	if n <= 0 {
		return nil
	}
	r.mu.Lock()
	r.firstKey = e.Key
	r.mu.Unlock()
	return e.Key
}

// readChecksummed reads a crc-prefixed block at off. With fc set the
// payload is ciphertext, decrypted under the AAD bound to kind+off.
func readChecksummed(f *os.File, off int64, fc *encrypt.FileCipher, kind byte) ([]byte, error) {
	var hdr [8]byte
	if _, err := f.ReadAt(hdr[:], off); err != nil {
		return nil, err
	}
	length := binary.LittleEndian.Uint32(hdr[4:8])
	payload := make([]byte, length)
	if _, err := f.ReadAt(payload, off+8); err != nil {
		return nil, err
	}
	if got := crc32.Checksum(payload, crcTable); got != binary.LittleEndian.Uint32(hdr[0:4]) {
		return nil, fmt.Errorf("sst: checksum mismatch: %w", core.ErrCorrupt)
	}
	if fc != nil {
		plain, err := fc.Open(payload, encrypt.BlockAAD(kind, uint64(off)))
		if err != nil {
			return nil, fmt.Errorf("sst: block decrypt: %w", err)
		}
		return plain, nil
	}
	return payload, nil
}

// readChecksummedInto is readChecksummed with a caller-provided buffer:
// the payload is read into dst (grown as needed) instead of a fresh
// allocation. Streaming callers use it so a whole-file pass allocates
// the block storage once instead of per block. A decrypted block is
// still decoded into fresh memory; the plaintext must not alias the
// encrypted payload.
func readChecksummedInto(f *os.File, off int64, fc *encrypt.FileCipher, kind byte, dst []byte) ([]byte, error) {
	var hdr [8]byte
	if _, err := f.ReadAt(hdr[:], off); err != nil {
		return nil, err
	}
	length := binary.LittleEndian.Uint32(hdr[4:8])
	if cap(dst) < int(length) {
		dst = make([]byte, length)
	}
	payload := dst[:length]
	if _, err := f.ReadAt(payload, off+8); err != nil {
		return nil, err
	}
	if got := crc32.Checksum(payload, crcTable); got != binary.LittleEndian.Uint32(hdr[0:4]) {
		return nil, fmt.Errorf("sst: checksum mismatch: %w", core.ErrCorrupt)
	}
	if fc != nil {
		plain, err := fc.Open(payload, encrypt.BlockAAD(kind, uint64(off)))
		if err != nil {
			return nil, fmt.Errorf("sst: block decrypt: %w", err)
		}
		return plain, nil
	}
	return payload, nil
}

// Close closes the file and drops the block cache.
func (r *Reader) Close() error {
	r.mu.Lock()
	r.closed = true
	r.mu.Unlock()
	return r.f.Close()
}

// Count returns the number of entries.
func (r *Reader) Count() uint64 { return r.count }

// SeqRange returns min and max sequence numbers in the file.
func (r *Reader) SeqRange() (uint64, uint64) { return r.minSeq, r.maxSeq }

// FindBlock returns the index of the first block whose last key >= key.
func (r *Reader) FindBlock(key []byte) int {
	return sort.Search(len(r.index), func(i int) bool {
		return core.Entry{Key: r.index[i].lastKey}.CompareKey(key) >= 0
	})
}

// Block loads (and caches) block i's payload. Blocks are pread and
// crc-verified on first use, then served from the reader's bounded
// cache (plaintext and decrypted ciphertext alike); a block bigger
// than the cache capacity is read fresh on every call.
func (r *Reader) Block(i int) ([]byte, error) {
	ie := r.index[i]
	if r.shared != nil {
		if b, ok := r.shared.get(r.fid, ie.offset); ok {
			return b, nil
		}
		b, err := readChecksummed(r.f, ie.offset, r.fc, encrypt.BlockData)
		if err != nil {
			return nil, err
		}
		r.shared.put(r.fid, ie.offset, b)
		return b, nil
	}
	if r.cache != nil {
		if b, ok := r.cache.get(ie.offset); ok {
			return b, nil
		}
	}
	b, err := readChecksummed(r.f, ie.offset, r.fc, encrypt.BlockData)
	if err != nil {
		return nil, err
	}
	if r.cache != nil {
		r.cache.put(ie.offset, b)
	}
	return b, nil
}

// Get returns the newest version of key with seq <= at from this file.
func (r *Reader) Get(key []byte, at uint64) (core.Entry, bool, error) {
	i := r.FindBlock(key)
	if i >= len(r.index) {
		return core.Entry{}, false, nil
	}
	b, err := r.Block(i)
	if err != nil {
		return core.Entry{}, false, err
	}
	best, found := decodeGet(b, key, at, r.ver >= 4)
	return best, found, nil
}

// decodeGet scans a data block for key's newest version <= at.
// decodeScratch is a reusable decode buffer pair.
type decodeScratch struct {
	key, val []byte
}

var scratchPool = sync.Pool{New: func() any { return new(decodeScratch) }}

// decodeGet scans a block for key's newest version <= at, decoding into
// pooled scratch buffers and copying only the winning entry.
func decodeGet(b []byte, key []byte, at uint64, hasTime bool) (core.Entry, bool) {
	sc := scratchPool.Get().(*decodeScratch)
	defer scratchPool.Put(sc)
	var best core.Entry
	found := false
	pos := 0
	for pos < len(b) {
		// Decode just the key length and compare the raw key bytes in
		// place first. A non-matching entry skips the rest of its
		// header and value without touching the scratch buffers; only
		// an actual key match pays for a full decode-and-copy.
		kl, n := binary.Uvarint(b[pos:])
		if n <= 0 {
			return core.Entry{}, false
		}
		keyStart := pos + n
		if kl > uint64(len(b)-keyStart) {
			return core.Entry{}, false
		}
		c := bytes.Compare(b[keyStart:keyStart+int(kl)], key)
		if c < 0 {
			next := skipEntry(b, keyStart+int(kl), hasTime)
			if next <= 0 {
				return core.Entry{}, false
			}
			pos = next
			continue
		}
		if c > 0 {
			break
		}
		e, n := decodeEntryInto(b[pos:], sc.key, sc.val, hasTime)
		if n <= 0 {
			return core.Entry{}, false
		}
		sc.key, sc.val = e.Key, e.Value
		pos += n
		if e.Seq <= at && (!found || e.Seq > best.Seq) {
			// Winner: copy out of the scratch buffers.
			best.Key = append([]byte(nil), e.Key...)
			best.Value = append([]byte(nil), e.Value...)
			best.Seq, best.Kind = e.Seq, e.Kind
			found = true
		}
	}
	return best, found
}

// skipEntry advances pos past kind+seq+optional write time+value length
// and value, starting just after an entry's key bytes. It walks the
// same fields decodeEntryInto does, without decoding them. Returns the
// next entry's offset, or 0 on a malformed or truncated entry.
func skipEntry(b []byte, pos int, hasTime bool) int {
	if pos >= len(b) {
		return 0
	}
	pos++ // kind
	_, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		return 0
	}
	pos += n
	if hasTime {
		if pos+8 > len(b) {
			return 0
		}
		pos += 8
	}
	vl, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		return 0
	}
	pos += n
	if vl > uint64(len(b)-pos) {
		return 0
	}
	return pos + int(vl)
}

// decodeEntryInto decodes one entry into reusable key/value buffers
// (append semantics; the buffers grow as needed). The returned Entry
// aliases the buffers and stays valid only until the next decode.
func decodeEntryInto(b []byte, keyBuf, valBuf []byte, hasTime bool) (core.Entry, int) {
	pos := 0
	kl, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		return core.Entry{}, 0
	}
	pos += n
	if kl > uint64(len(b)-pos) {
		return core.Entry{}, 0
	}
	keyBuf = append(keyBuf[:0], b[pos:pos+int(kl)]...)
	pos += int(kl)
	if pos >= len(b) {
		return core.Entry{}, 0
	}
	kind := b[pos]
	pos++
	seq, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		return core.Entry{}, 0
	}
	pos += n
	wt := int64(0)
	if hasTime {
		if pos+8 > len(b) {
			return core.Entry{}, 0
		}
		wt = int64(binary.LittleEndian.Uint64(b[pos:]))
		pos += 8
	}
	vl, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		return core.Entry{}, 0
	}
	pos += n
	if vl > uint64(len(b)-pos) {
		return core.Entry{}, 0
	}
	valBuf = append(valBuf[:0], b[pos:pos+int(vl)]...)
	pos += int(vl)
	return core.Entry{Key: keyBuf, Value: valBuf, Seq: seq, Kind: kind, WriteTime: wt}, pos
}

// decodeEntry decodes one entry; returns bytes consumed, or n<=0 on error.
func decodeEntry(b []byte, hasTime bool) (core.Entry, int) {
	pos := 0
	kl, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		return core.Entry{}, 0
	}
	pos += n
	if kl > uint64(len(b)-pos) {
		return core.Entry{}, 0
	}
	key := append([]byte(nil), b[pos:pos+int(kl)]...)
	pos += int(kl)
	if pos >= len(b) {
		return core.Entry{}, 0
	}
	kind := b[pos]
	pos++
	seq, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		return core.Entry{}, 0
	}
	pos += n
	wt := int64(0)
	if hasTime {
		if pos+8 > len(b) {
			return core.Entry{}, 0
		}
		wt = int64(binary.LittleEndian.Uint64(b[pos:]))
		pos += 8
	}
	vl, n := binary.Uvarint(b[pos:])
	if n <= 0 {
		return core.Entry{}, 0
	}
	pos += n
	if vl > uint64(len(b)-pos) {
		return core.Entry{}, 0
	}
	val := append([]byte(nil), b[pos:pos+int(vl)]...)
	pos += int(vl)
	return core.Entry{Key: key, Value: val, Seq: seq, Kind: kind, WriteTime: wt}, pos
}

// Iter returns an iterator over the whole file (all versions).
func (r *Reader) Iter() *BlockIter {
	return &BlockIter{r: r, blockIdx: 0}
}

// IterUncached returns a streaming iterator that never inserts blocks
// into the shared or private cache. A block the read path already
// cached is still used (a free hit, and the cached bytes are
// immutable); a miss reads into the iterator's own double buffer
// instead of caching. Built for whole-file streaming (compaction,
// verify), where cold blocks would otherwise evict hot ones from a
// cache sized for a working set. Entries stay valid until the
// iterator loads the block after next: mergeIter's copy-on-Next
// contract keeps that safe, anything retained longer must copy.
func (r *Reader) IterUncached() *BlockIter {
	return &BlockIter{r: r, blockIdx: 0, uncached: true}
}

// cachedBlock returns block i's payload only when it is already in the
// shared or private cache. It never reads or inserts.
func (r *Reader) cachedBlock(i int) ([]byte, bool) {
	ie := r.index[i]
	if r.shared != nil {
		return r.shared.get(r.fid, ie.offset)
	}
	if r.cache != nil {
		return r.cache.get(ie.offset)
	}
	return nil, false
}

// SeekGE returns an iterator positioned BEFORE the first entry with
// key >= start and seq <= at; the caller's first Next() yields it.
func (r *Reader) SeekGE(start []byte, at uint64) (*BlockIter, error) {
	it := &BlockIter{r: r, blockIdx: r.FindBlock(start)}
	for {
		if it.blockIdx >= len(r.index) {
			return it, nil
		}
		b, err := r.Block(it.blockIdx)
		if err != nil {
			return nil, err
		}
		it.buf, it.pos = b, 0
		for it.pos < len(it.buf) {
			e, n := decodeEntryInto(it.buf[it.pos:], it.keyBuf, it.valBuf, r.ver >= 4)
			if n <= 0 {
				return nil, fmt.Errorf("sst: bad block: %w", core.ErrCorrupt)
			}
			if e.CompareKey(start) >= 0 {
				if e.Seq <= at {
					return it, nil // pos already at the target
				}
				it.pos += n // version too new for this snapshot
				continue
			}
			it.pos += n
		}
		it.blockIdx++ // block exhausted, move to the next one
	}
}
