// Package wal implements a checksummed write-ahead log.
//
// Record layout (little endian):
//
//	crc32   uint32   -- of the payload below
//	length  uint32   -- payload length
//	payload:
//	  seq      uint64  -- commit sequence, shared by the whole batch
//	  nentries uint32
//	  per entry:
//	    kind   byte
//	    klen   uint32
//	    key    bytes
//	    vlen   uint32
//	    value  bytes
//
// A batch (one transaction commit) is a single record, so recovery either
// sees all of a commit or none of it. Any torn or corrupted tail is
// detected by CRC and truncated on open.
package wal

import (
	"bufio"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"gitlab.com/emperormk01/flint/internal/core"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

const headerSize = 8 // crc + length

// Record is one batch to append: a commit sequence plus its entries.
type Record struct {
	Seq     uint64
	Entries []core.Entry
}

// WAL is an append-only log with group commit: concurrent appends share
// one fsync. A dedicated syncer goroutine drains the queue of durability
// requests, fsyncs once for the whole group, and wakes them all together
// (the pebble/rocksdb pattern).
type WAL struct {
	mu      sync.Mutex
	leadMu  sync.Mutex // serializes batch cycles (swap+write+sync) and truncates
	f       *os.File
	path    string
	size    int64
	sync    bool            // durability: every append waits for write+fdatasync
	buf     []byte          // pending, not-yet-written bytes
	spare   []byte          // the buffer a finished cycle handed back, reused next cycle
	flushAt int64           // buffered mode: signal the worker once buf grows this large (0 = signal every append)
	maxBuf  int             // backpressure cap on pending unwritten bytes; a writer that hits it drains the queue itself
	gcDelay time.Duration   // group-commit window: when writers are already waiting, hold the fdatasync this long to let more pile in
	q       chan chan error // durability requests, drained one batch at a time
	wake    chan struct{}   // droppable "there is work" signal for the syncer
	stop    chan struct{}
	wg      sync.WaitGroup
	werr    error // sticky write/sync error, surfaced by Sync/Close
}

// Open opens (creating if needed) the WAL at path.
func Open(path string, sync bool) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	w := &WAL{f: f, path: path, size: st.Size(), sync: sync}
	w.maxBuf = 32 << 20 // pending unwritten bytes cap: bounded memory under write pressure
	w.q = make(chan chan error, 1024)
	w.wake = make(chan struct{}, 1)
	w.stop = make(chan struct{})
	w.wg.Add(1)
	go w.syncLoop()
	return w, nil
}

// syncLoop is the write queue worker: it batches every byte queued when
// it wakes into one write(), and one fdatasync when any of them asked
// for durability (the pebble write-queue pattern).
func (w *WAL) syncLoop() {
	defer w.wg.Done()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case <-w.wake:
		case <-tick.C:
		case <-w.stop:
			return
		}
		w.cycle()
	}
}

// cycle runs one batch cycle under leadMu (the syncer's entry point).
func (w *WAL) cycle() error {
	w.leadMu.Lock()
	defer w.leadMu.Unlock()
	return w.doCycle(false)
}

// doCycle drains every queued durability request, swaps out the pending
// buffer, writes it, and (when any request asked for durability) one
// fdatasync for the whole group. It runs with leadMu already held, so
// swaps and writes stay in order even when a writer runs the cycle
// itself. Requests are drained before the swap: a request is only
// queued after its bytes entered buf, so one swap covers every drained
// request and a reply never claims bytes it did not write. force
// fdatasyncs even with an empty queue (the inline leader's own demand).
func (w *WAL) doCycle(force bool) error {
	group := make([]chan error, 0, 8)
	w.mu.Lock()
	for {
		select {
		case r := <-w.q:
			if r != nil {
				group = append(group, r)
			}
		default:
			goto drained
		}
	}
drained:
	pend := w.buf
	w.buf = w.spare[:0]
	w.spare = pend
	werr := w.werr
	w.mu.Unlock()

	if werr == nil && len(pend) > 0 {
		if _, err := w.f.Write(pend); err != nil {
			werr = err
		}
	}
	// Group-commit window: writers are already waiting, so give their
	// peers the window to join this batch. A second drain-then-swap
	// covers the bytes they appended while we held the first write,
	// and the single fdatasync below covers both writes.
	if werr == nil && w.gcDelay > 0 && len(group) > 0 {
		time.Sleep(w.gcDelay)
		w.mu.Lock()
		for {
			select {
			case r := <-w.q:
				if r != nil {
					group = append(group, r)
				}
			default:
				goto drained2
			}
		}
	drained2:
		pend2 := w.buf
		w.buf = w.spare[:0]
		w.spare = pend2
		w.mu.Unlock()
		if len(pend2) > 0 {
			if _, err := w.f.Write(pend2); err != nil {
				werr = err
			}
		}
	}
	if werr == nil && (len(group) > 0 || force) {
		if err := fdatasync(w.f); err != nil {
			werr = err
		}
	}
	if werr != nil {
		w.mu.Lock()
		if w.werr == nil {
			w.werr = werr
		}
		w.mu.Unlock()
	}
	for _, r := range group {
		r <- werr
	}
	return werr
}

// commitWait makes the caller's bytes durable (or, with sync off,
// flushed): when no other writer is leading the cycle it runs inline
// (no goroutine hop, the common single-writer case), otherwise it hands
// the work to the syncer and waits for the shared fdatasync.
func (w *WAL) commitWait() error {
	if w.leadMu.TryLock() {
		err := w.doCycle(true)
		w.leadMu.Unlock()
		return err
	}
	req := make(chan error, 1)
	w.q <- req
	select {
	case w.wake <- struct{}{}:
	default:
	}
	if err := <-req; err != nil {
		return err
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.werr
}

func fdatasync(f *os.File) error {
	return syscall.Fdatasync(int(f.Fd()))
}

// Append encodes one batch record into the write buffer. With syncing
// on it then waits for a write+fdatasync covering it, shared with any
// concurrent appends (group commit).
func (w *WAL) Append(rec Record) error {
	w.mu.Lock()
	if w.werr != nil {
		err := w.werr
		w.mu.Unlock()
		return err
	}
	// Backpressure: once pending unwritten bytes hit the cap, this
	// writer drains the queue itself (a write-only cycle, no sync)
	// instead of letting the buffer grow without bound.
	if len(w.buf) >= w.maxBuf {
		w.mu.Unlock()
		if err := w.cycle(); err != nil {
			return err
		}
		w.mu.Lock()
	}
	err := w.appendLocked(rec)
	w.mu.Unlock()
	if err != nil {
		return err
	}
	if !w.sync {
		// No durability requested: wake the worker only when the buffer
		// is full (buffered mode) or on every append (flush-as-we-go).
		w.mu.Lock()
		wake := w.flushAt <= 0 || int64(len(w.buf)) >= w.flushAt
		w.mu.Unlock()
		if wake {
			select {
			case w.wake <- struct{}{}:
			default:
			}
		}
		return nil
	}
	return w.commitWait()
}

func (w *WAL) appendLocked(rec Record) error {
	if len(rec.Entries) == 0 {
		return nil
	}
	// Encode straight into the write buffer; the queue worker batches
	// everything queued into one write() syscall.
	start := len(w.buf)
	w.buf = append(w.buf, 0, 0, 0, 0, 0, 0, 0, 0) // crc + length placeholder
	w.buf = binary.LittleEndian.AppendUint64(w.buf, rec.Seq)
	w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(rec.Entries)))
	for _, e := range rec.Entries {
		w.buf = append(w.buf, e.Kind)
		w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(e.Key)))
		w.buf = append(w.buf, e.Key...)
		w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(e.Value)))
		w.buf = append(w.buf, e.Value...)
	}
	payload := w.buf[start+headerSize:]
	crc := crc32.Checksum(payload, crcTable)
	binary.LittleEndian.PutUint32(w.buf[start:start+4], crc)
	binary.LittleEndian.PutUint32(w.buf[start+4:start+8], uint32(len(payload)))
	w.size += int64(len(w.buf) - start) // logical size; bytes hit disk via the queue
	return nil
}

// Size returns the current file size in bytes.
func (w *WAL) Size() int64 {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.size
}

// SetFlushThreshold turns on buffered mode: bytes sit in memory until
// the buffer reaches n bytes or 50ms passes (or Sync/Close run). Trades
// a bounded loss window on process kill for far fewer write syscalls.
// Only meaningful with syncing off; n <= 0 restores flush-per-append.
func (w *WAL) SetFlushThreshold(n int64) {
	w.mu.Lock()
	if n > 0 && n*2 > int64(w.maxBuf) {
		w.maxBuf = int(n * 2)
	}
	w.flushAt = n
	w.mu.Unlock()
}

// SetGroupCommitDelay sets the group-commit window: when a batch cycle
// already has writers waiting, it holds the fdatasync this long to let
// concurrent commits join the same fsync. Zero (the default) syncs as
// soon as the batch is written. Costs waiting writers the window's
// latency; buys shared fsyncs under concurrent write load.
func (w *WAL) SetGroupCommitDelay(d time.Duration) {
	w.gcDelay = d
}

// Sync flushes buffered bytes and the file to stable storage.
func (w *WAL) Sync() error {
	return w.commitWait()
}

// TruncateEmpty empties the log (used right after a full memtable flush,
// when every buffered record is already safe in an SST).
func (w *WAL) TruncateEmpty() error {
	w.leadMu.Lock()
	defer w.leadMu.Unlock()
	w.mu.Lock()
	w.buf = w.buf[:0]
	w.spare = nil
	w.size = 0
	w.werr = nil
	w.mu.Unlock()
	if err := w.f.Truncate(0); err != nil {
		return err
	}
	if _, err := w.f.Seek(0, io.SeekStart); err != nil {
		return err
	}
	return w.f.Sync()
}

// Close flushes everything, stops the queue worker and closes the file.
func (w *WAL) Close() error {
	err := w.commitWait() // drain: write remaining buffer (+sync)
	close(w.stop)
	w.wg.Wait()
	w.mu.Lock()
	if werr := w.werr; err == nil {
		err = werr
	}
	w.mu.Unlock()
	if cerr := w.f.Close(); err == nil {
		err = cerr
	}
	return err
}

// Replay reads every valid record from the log. If the tail is torn or
// corrupt, it reports recovered entries plus the byte offset of the last
// good record so the caller can truncate.
func Replay(path string) (recs []Record, goodSize int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, 0, nil
		}
		return nil, 0, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<16)
	for {
		var hdr [headerSize]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return recs, goodSize, nil // clean end or torn header: stop
			}
			return recs, goodSize, err
		}
		want := binary.LittleEndian.Uint32(hdr[0:4])
		length := binary.LittleEndian.Uint32(hdr[4:8])
		if length == 0 || length > 1<<30 {
			return recs, goodSize, nil // implausible length: torn tail
		}
		payload := make([]byte, length)
		if _, err := io.ReadFull(r, payload); err != nil {
			return recs, goodSize, nil // torn tail
		}
		if got := crc32.Checksum(payload, crcTable); got != want {
			return recs, goodSize, nil // corrupt tail
		}
		rec, err := decodeRecord(payload)
		if err != nil {
			// Corruption policy: stop replay at the first record that
			// fails to decode and treat everything from here on as the
			// corrupt tail (Open truncates to goodSize). The CRC passed,
			// so this is an encoder/decoder mismatch rather than torn
			// bytes; losing the tail beats refusing to open.
			return recs, goodSize, nil
		}
		recs = append(recs, rec)
		goodSize += int64(headerSize) + int64(length)
	}
}

// TruncateTo cuts the file down to goodSize bytes after a partial write.
func TruncateTo(path string, goodSize int64) error {
	return os.Truncate(path, goodSize)
}

func decodeRecord(p []byte) (Record, error) {
	if len(p) < 12 {
		return Record{}, errors.New("short record")
	}
	seq := binary.LittleEndian.Uint64(p[0:8])
	n := binary.LittleEndian.Uint32(p[8:12])
	p = p[12:]
	rec := Record{Seq: seq, Entries: make([]core.Entry, 0, n)}
	for i := uint32(0); i < n; i++ {
		if len(p) < 9 {
			return Record{}, errors.New("short entry")
		}
		e := core.Entry{Kind: p[0]}
		klen := binary.LittleEndian.Uint32(p[1:5])
		p = p[5:]
		if int64(len(p)) < int64(klen)+4 {
			return Record{}, errors.New("short entry body")
		}
		e.Key = append([]byte(nil), p[:klen]...)
		p = p[klen:]
		vlen := binary.LittleEndian.Uint32(p[0:4])
		p = p[4:]
		if int64(len(p)) < int64(vlen) {
			return Record{}, errors.New("short entry body")
		}
		e.Value = append([]byte(nil), p[:vlen]...)
		p = p[vlen:]
		e.Seq = seq
		rec.Entries = append(rec.Entries, e)
	}
	return rec, nil
}

// Rename rotates the file path (kept for future segmented WAL).
func SegmentPath(dir string) string { return filepath.Join(dir, "wal.log") }
