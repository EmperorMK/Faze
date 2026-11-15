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
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

const headerSize = 8 // crc + length

// walV4Flag marks a record whose entries carry an 8-byte write time
// after their value. It rides the top bit of nentries, which stays
// well under 2^31 in any real batch, so a reader can tell v4 records
// from pre-v4 ones with no file header change. Pre-v4 WAL files (and
// pre-v4 records in any file) decode with write time 0, i.e. unknown:
// such entries are never age-expired.
const walV4Flag = uint32(1) << 31

// walStreamThreshold is the payload size above which a record is
// written straight to the file instead of parked in the pending
// buffer. A record this big would grow buf to hold it, and buf keeps
// that capacity for the WAL's lifetime, so one oversized commit
// permanently reserved its own size in RAM. 4 MiB: small records
// still batch, big ones stream.
const walStreamThreshold = 4 << 20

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
	f       fileHandle
	path    string
	size    int64
	sync    bool            // durability: every append waits for write+fdatasync
	buf     []byte          // pending, not-yet-written bytes
	spare   []byte          // the buffer a finished cycle handed back, reused next cycle
	flushAt int64           // async mode: signal the worker once buf grows this large (0 = signal every append; set by SetFlushThreshold, default 1 MiB at open)
	maxBuf  int             // backpressure cap on pending unwritten bytes; a writer that hits it drains the queue itself
	gcDelay time.Duration   // group-commit window: when writers are already waiting, hold the fdatasync this long to let more pile in
	q       chan chan error // durability requests, drained one batch at a time
	wake    chan struct{}   // droppable "there is work" signal for the syncer
	stop    chan struct{}
	wg      sync.WaitGroup
	werr    error               // sticky write/sync error (transient errors do not stick), surfaced by Sync/Close
	enc     *encrypt.FileCipher // at-rest encryption; nil = plaintext file
	hdr     []byte              // this file's encrypted header (rewritten after truncate)
	encbuf  []byte              // scratch: plaintext record payload before sealing
	group   []chan error        // leader's scratch: the batch's waiters; touched only under leadMu
}

// fileHandle is the slice of *os.File the log touches; tests wrap it to
// inject write failures.
type fileHandle interface {
	Write([]byte) (int, error)
	Truncate(int64) error
	Seek(int64, int) (int64, error)
	Sync() error
	ReadAt([]byte, int64) (int, error)
	Stat() (os.FileInfo, error)
	Fd() uintptr
	Close() error
}

// transientErr reports whether a write or sync error is the kind a
// retry can clear: the volume filled up, a quota was hit, or the file
// table ran out. Such errors return to the caller without wedging the
// log; the next append re-attempts the write. Anything else (I/O
// faults, corruption) is sticky and fail-stops appends until recovery.
func transientErr(err error) bool {
	for _, e := range []error{
		syscall.ENOSPC, syscall.EDQUOT, syscall.ENFILE, syscall.EMFILE,
	} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// Encrypted reports whether this WAL file encrypts its records at rest.
func (w *WAL) Encrypted() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.enc != nil
}

// Open opens (creating if needed) the WAL at path. cfg enables at-rest
// encryption: a fresh file is created encrypted, and an existing
// encrypted file requires the key it was sealed under (wrong key or no
// key is refused with encrypt.ErrWrongKey / encrypt.ErrEncrypted). A
// file's mode is fixed at creation and kept on reopen, so opening a
// plaintext WAL with a key set continues in plaintext until the file is
// truncated (new files honor cfg).
func Open(path string, sync bool, cfg *encrypt.Config) (*WAL, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o644)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	size := st.Size()
	var enc *encrypt.FileCipher
	var hdr []byte
	if size > 0 {
		prefix := make([]byte, 16)
		if _, err := f.ReadAt(prefix, 0); err != nil {
			f.Close()
			return nil, err
		}
		if encrypt.IsEncrypted(prefix) {
			if cfg == nil {
				f.Close()
				return nil, fmt.Errorf("wal %s: %w", path, encrypt.ErrEncrypted)
			}
			enc, hdr, err = openExisting(f, cfg)
			if err != nil {
				f.Close()
				return nil, err
			}
		}
	} else if cfg != nil {
		enc, hdr, err = cfg.NewFile(encrypt.ScopeWAL)
		if err != nil {
			f.Close()
			return nil, err
		}
		if _, err := f.Write(hdr); err != nil {
			f.Close()
			return nil, err
		}
		if err := f.Sync(); err != nil {
			f.Close()
			return nil, err
		}
		size = int64(len(hdr))
	}
	w := &WAL{f: f, path: path, size: size, sync: sync, enc: enc, hdr: hdr}
	w.maxBuf = 4 << 20 // pending unwritten bytes cap: bounded memory under write pressure (SetFlushThreshold raises it to twice its threshold)
	if !sync {
		// Async mode coalesces flushes: the worker is woken by buffer
		// size, not per append, and the syncLoop's 50ms tick covers the
		// tail. A per-append wake makes the worker write tiny chunks and
		// dominated the async put profile with file syscalls.
		w.flushAt = 1 << 20
	}
	w.q = make(chan chan error, 1024)
	w.wake = make(chan struct{}, 1)
	w.stop = make(chan struct{})
	w.wg.Add(1)
	go w.syncLoop()
	return w, nil
}

// openExisting parses the encrypted header at the start of an existing
// WAL file and unwraps its data key.
func openExisting(f *os.File, cfg *encrypt.Config) (*encrypt.FileCipher, []byte, error) {
	prefix := make([]byte, 16)
	if _, err := f.ReadAt(prefix, 0); err != nil {
		return nil, nil, err
	}
	hl, err := encrypt.HeaderLen(prefix)
	if err != nil {
		return nil, nil, err
	}
	hdr := make([]byte, hl)
	if _, err := f.ReadAt(hdr, 0); err != nil {
		return nil, nil, err
	}
	fc, err := cfg.OpenFile(hdr, encrypt.ScopeWAL)
	if err != nil {
		return nil, nil, err
	}
	return fc, hdr, nil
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

// walRetainCap bounds the buffers a finished cycle parks for reuse:
// after a burst, RAM snaps back to this instead of holding an
// oversized scratch until the log closes. Async mode coalesces into
// flushAt-sized buffers, so its cap rides at twice the threshold.
// Caller holds w.mu (it reads flushAt).
func (w *WAL) walRetainCap() int {
	rc := 256 << 10
	if w.flushAt > 0 {
		if c := int(w.flushAt) * 2; c > rc {
			rc = c
		}
	}
	return rc
}

// doCycle drains every queued durability request, swaps out the pending
// buffer, writes it, and (when any request asked for durability) one
// fdatasync for the whole group. It runs with leadMu already held, so
// swaps and writes stay in order even when a writer runs the cycle
// itself. Requests are drained before the swap: a request is only
// queued after its bytes entered buf, so one swap covers every drained
// request and a reply never claims bytes it did not write. force
// fdatasyncs even with an empty queue (the inline leader's own demand).
// A transient error (volume full, quota hit) returns to the batch's
// waiters without wedging the log: the failed write's partial tail is
// truncated back and the next append re-attempts it. Any other write or
// sync error stays sticky (see werr) and fail-stops appends.
func (w *WAL) doCycle(force bool) error {
	group := w.group[:0]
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
	if len(pend) > w.maxBuf || cap(pend) > w.walRetainCap() {
		// A record batch this large grew buf past the cap, or its
		// buffer is bigger than the swap ever needs to hold; keep
		// the capacity only while it is in flight, then release it
		// instead of parking it in the swap forever.
		w.spare = nil
	} else {
		w.spare = pend
	}
	disk := w.size - int64(len(pend)) // file bytes before this cycle's write
	werr := w.werr
	var sticky bool
	w.mu.Unlock()

	if werr == nil && len(pend) > 0 {
		if _, err := w.f.Write(pend); err != nil {
			werr = err
			sticky = !w.recoverTail(disk) || !transientErr(err)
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
		if len(pend2) > w.maxBuf || cap(pend2) > w.walRetainCap() {
			w.spare = nil
		} else {
			w.spare = pend2
		}
		disk2 := w.size - int64(len(pend2))
		w.mu.Unlock()
		if len(pend2) > 0 {
			if _, err := w.f.Write(pend2); err != nil {
				werr = err
				sticky = !w.recoverTail(disk2) || !transientErr(err)
			}
		}
	}
	if werr == nil && (len(group) > 0 || force) {
		if err := fdatasync(w.f); err != nil {
			werr = err
			sticky = !transientErr(err)
		}
	}
	if werr != nil && sticky {
		w.mu.Lock()
		if w.werr == nil {
			w.werr = werr
		}
		w.mu.Unlock()
	}
	for _, r := range group {
		r <- werr
	}
	w.group = group
	return werr
}

// recoverTail restores the file after a failed write: truncate removes
// the partial record (the torn tail recovery would discard anyway) and
// size drops the failed batch's bytes. The next write lands on the
// truncated end (the log opens with O_APPEND), so appends re-issue
// cleanly. Returns false when the tail cannot be trusted; the caller
// fail-stops.
func (w *WAL) recoverTail(disk int64) bool {
	if err := w.f.Truncate(disk); err != nil {
		return false
	}
	w.mu.Lock()
	w.size = disk
	w.mu.Unlock()
	return true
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
	var err error
	if w.enc == nil && walPayloadLen(rec) >= walStreamThreshold {
		// A record too big to park: stream it to the file. w.mu must
		// drop first — the streamed path takes leadMu, which doCycle
		// holds while taking w.mu.
		w.mu.Unlock()
		err = w.appendStreamed(rec)
	} else {
		err = w.appendLocked(rec)
		w.mu.Unlock()
	}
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
	if w.enc != nil {
		return w.appendEncryptedLocked(rec)
	}
	// Encode straight into the write buffer; the queue worker batches
	// everything queued into one write() syscall.
	start := len(w.buf)
	w.buf = append(w.buf, 0, 0, 0, 0, 0, 0, 0, 0) // crc + length placeholder
	w.buf = binary.LittleEndian.AppendUint64(w.buf, rec.Seq)
	w.buf = binary.LittleEndian.AppendUint32(w.buf, walV4Flag|uint32(len(rec.Entries)))
	for _, e := range rec.Entries {
		w.buf = append(w.buf, e.Kind)
		w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(e.Key)))
		w.buf = append(w.buf, e.Key...)
		w.buf = binary.LittleEndian.AppendUint32(w.buf, uint32(len(e.Value)))
		w.buf = append(w.buf, e.Value...)
		w.buf = binary.LittleEndian.AppendUint64(w.buf, uint64(e.WriteTime))
	}
	payload := w.buf[start+headerSize:]
	crc := crc32.Checksum(payload, crcTable)
	binary.LittleEndian.PutUint32(w.buf[start:start+4], crc)
	binary.LittleEndian.PutUint32(w.buf[start+4:start+8], uint32(len(payload)))
	w.size += int64(len(w.buf) - start) // logical size; bytes hit disk via the queue
	return nil
}

// walPayloadLen returns a record's encoded plaintext payload size.
func walPayloadLen(rec Record) int {
	n := 12 // seq + nentries
	for _, e := range rec.Entries {
		n += 17 + len(e.Key) + len(e.Value) // kind+klen+vlen+wtime
	}
	return n
}

// appendStreamed writes a record whose payload reaches walStreamThreshold
// straight to the file instead of growing buf to hold it. The record
// layout is identical to the buffered path ([crc][length][payload]), so
// recovery cannot tell the two apart. The write runs under leadMu:
// buffered bytes flush first so file order keeps matching sequence
// order, and appends that land during the write sit in buf behind it.
// The checksum is taken without materializing the payload (values fold
// in place), and w.size moves only after every byte is on disk, so a
// failed write leaves the accounting untouched. A transient write
// error truncates the partial tail like doCycle; anything else is
// sticky. (Encrypted records keep the buffered path: the cipher seals
// the whole payload in one blob.)
func (w *WAL) appendStreamed(rec Record) error {
	w.leadMu.Lock()
	defer w.leadMu.Unlock()
	if err := w.doCycle(false); err != nil {
		return err
	}
	w.mu.Lock()
	disk := w.size - int64(len(w.buf)) // file bytes before this record
	w.mu.Unlock()

	// Pass 1: checksum the payload in place, no copy of the big bytes.
	crc := crc32.Update(0, crcTable, binary.LittleEndian.AppendUint64(nil, rec.Seq))
	crc = crc32.Update(crc, crcTable, binary.LittleEndian.AppendUint32(nil, walV4Flag|uint32(len(rec.Entries))))
	for _, e := range rec.Entries {
		head := make([]byte, 0, 9+len(e.Key))
		head = append(head, e.Kind)
		head = binary.LittleEndian.AppendUint32(head, uint32(len(e.Key)))
		head = append(head, e.Key...)
		head = binary.LittleEndian.AppendUint32(head, uint32(len(e.Value)))
		crc = crc32.Update(crc, crcTable, head)
		crc = crc32.Update(crc, crcTable, e.Value)
		tail := binary.LittleEndian.AppendUint64(nil, uint64(e.WriteTime))
		crc = crc32.Update(crc, crcTable, tail)
	}
	plen := walPayloadLen(rec)

	// Pass 2: write the same layout straight out. Values go in one
	// Write each, from the caller's memory, never through a buffer.
	hdr := make([]byte, 8)
	binary.LittleEndian.PutUint32(hdr, crc)
	binary.LittleEndian.PutUint32(hdr[4:], uint32(plen))
	if _, err := w.f.Write(hdr); err != nil {
		return w.streamFailed(disk, err)
	}
	seqFlag := binary.LittleEndian.AppendUint64(nil, rec.Seq)
	seqFlag = binary.LittleEndian.AppendUint32(seqFlag, walV4Flag|uint32(len(rec.Entries)))
	if _, err := w.f.Write(seqFlag); err != nil {
		return w.streamFailed(disk, err)
	}
	for _, e := range rec.Entries {
		head := make([]byte, 0, 9+len(e.Key))
		head = append(head, e.Kind)
		head = binary.LittleEndian.AppendUint32(head, uint32(len(e.Key)))
		head = append(head, e.Key...)
		head = binary.LittleEndian.AppendUint32(head, uint32(len(e.Value)))
		if _, err := w.f.Write(head); err != nil {
			return w.streamFailed(disk, err)
		}
		if len(e.Value) > 0 {
			if _, err := w.f.Write(e.Value); err != nil {
				return w.streamFailed(disk, err)
			}
		}
		tail := binary.LittleEndian.AppendUint64(nil, uint64(e.WriteTime))
		if _, err := w.f.Write(tail); err != nil {
			return w.streamFailed(disk, err)
		}
	}
	w.mu.Lock()
	w.size += int64(8 + plen)
	w.mu.Unlock()
	return nil
}

// streamFailed rolls a streamed record back after a write error: the
// partial tail is truncated (recovery would discard it anyway) and the
// error is classified like doCycle's — transient errors return to the
// caller without wedging the log, anything else sticks.
func (w *WAL) streamFailed(disk int64, err error) error {
	sticky := !w.recoverTail(disk) || !transientErr(err)
	if sticky {
		w.mu.Lock()
		if w.werr == nil {
			w.werr = err
		}
		w.mu.Unlock()
	}
	return err
}

// appendEncryptedLocked encodes the record's plaintext payload into a
// scratch buffer, seals it (AAD bound to the record's file offset), and
// frames it with the same [crc][length] header the plaintext path uses,
// now covering the ciphertext. CRC gives the fast torn-tail check; the
// AEAD tag gives authenticity.
func (w *WAL) appendEncryptedLocked(rec Record) error {
	w.encbuf = w.encbuf[:0]
	w.encbuf = binary.LittleEndian.AppendUint64(w.encbuf, rec.Seq)
	w.encbuf = binary.LittleEndian.AppendUint32(w.encbuf, walV4Flag|uint32(len(rec.Entries)))
	for _, e := range rec.Entries {
		w.encbuf = append(w.encbuf, e.Kind)
		w.encbuf = binary.LittleEndian.AppendUint32(w.encbuf, uint32(len(e.Key)))
		w.encbuf = append(w.encbuf, e.Key...)
		w.encbuf = binary.LittleEndian.AppendUint32(w.encbuf, uint32(len(e.Value)))
		w.encbuf = append(w.encbuf, e.Value...)
		w.encbuf = binary.LittleEndian.AppendUint64(w.encbuf, uint64(e.WriteTime))
	}
	off := uint64(w.size)
	blob := w.enc.Seal(w.encbuf, encrypt.RecordAAD(off))
	start := len(w.buf)
	w.buf = append(w.buf, 0, 0, 0, 0, 0, 0, 0, 0)
	w.buf = append(w.buf, blob...)
	binary.LittleEndian.PutUint32(w.buf[start:start+4], crc32.Checksum(blob, crcTable))
	binary.LittleEndian.PutUint32(w.buf[start+4:start+8], uint32(len(blob)))
	w.size += int64(len(w.buf) - start)
	if cap(w.encbuf) > w.walRetainCap() {
		w.encbuf = nil // the oversized scratch is not worth keeping
	}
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
	if w.enc != nil {
		if _, err := w.f.Write(w.hdr); err != nil {
			return err
		}
		w.mu.Lock()
		w.size = int64(len(w.hdr))
		w.mu.Unlock()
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
// Replay reads every valid record from the log. cfg decrypts an
// encrypted WAL; a nil cfg on an encrypted file is refused. Wrong-key
// and no-key failures are reported as errors; a corrupt or torn record
// inside an otherwise readable file follows the truncation policy below.
// ReplayEach streams the log's records to fn one at a time, reusing a
// single payload buffer across records, so recovery never materializes
// the whole log in RAM. It returns goodSize, the byte count covered by
// the records it delivered: Open truncates the file back to this size,
// discarding any torn or corrupt tail. Corruption policy: stop replay
// at the first record that fails to decode and treat everything from
// here on as the corrupt tail; losing the tail beats refusing to open.
// A torn tail (short header, short payload, bad CRC, implausible
// length) stops the same way. An authenticated failure before any
// record decoded means the key is wrong (or the file mangled at its
// head): surface it instead of silently truncating. An fn error stops
// replay and is returned.
func ReplayEach(path string, cfg *encrypt.Config, fn func(Record) error) (goodSize int64, err error) {
	f, err := os.Open(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return 0, nil
		}
		return 0, err
	}
	defer f.Close()
	r := bufio.NewReaderSize(f, 1<<16)
	var fc *encrypt.FileCipher
	var off int64
	if st, serr := f.Stat(); serr == nil && st.Size() >= 16 {
		prefix := make([]byte, 16)
		if _, rerr := f.ReadAt(prefix, 0); rerr == nil && encrypt.IsEncrypted(prefix) {
			if cfg == nil {
				return 0, fmt.Errorf("wal %s: %w", path, encrypt.ErrEncrypted)
			}
			hl, herr := encrypt.HeaderLen(prefix)
			if herr != nil {
				return 0, herr
			}
			hdr := make([]byte, hl)
			if _, rerr := f.ReadAt(hdr, 0); rerr != nil {
				return 0, rerr
			}
			if fc, err = cfg.OpenFile(hdr, encrypt.ScopeWAL); err != nil {
				return 0, fmt.Errorf("wal %s: %w", path, err)
			}
			off = int64(hl)
			goodSize = off
			if _, derr := r.Discard(int(off)); derr != nil {
				return 0, derr
			}
		}
	}
	var buf []byte // the record payload buffer, reused across records
	decoded := 0
	for {
		var hdr [headerSize]byte
		if _, err := io.ReadFull(r, hdr[:]); err != nil {
			if err == io.EOF || err == io.ErrUnexpectedEOF {
				return goodSize, nil // clean end or torn header: stop
			}
			return goodSize, err
		}
		want := binary.LittleEndian.Uint32(hdr[0:4])
		length := binary.LittleEndian.Uint32(hdr[4:8])
		if length == 0 || length > 1<<30 {
			return goodSize, nil // implausible length: torn tail
		}
		if cap(buf) < int(length) {
			buf = make([]byte, length)
		} else {
			buf = buf[:length]
		}
		if _, err := io.ReadFull(r, buf); err != nil {
			return goodSize, nil // torn tail
		}
		if got := crc32.Checksum(buf, crcTable); got != want {
			return goodSize, nil // corrupt tail
		}
		data := buf
		if fc != nil {
			plain, derr := fc.Open(buf, encrypt.RecordAAD(uint64(off)))
			if derr != nil {
				// An authenticated-failure before any record decoded
				// means the key is wrong (or the file mangled at its
				// head): surface it instead of silently truncating.
				if decoded == 0 {
					return goodSize, fmt.Errorf("wal %s: first record: %w", path, derr)
				}
				return goodSize, nil // corrupt tail
			}
			data = plain
		}
		rec, err := decodeRecord(data)
		if err != nil {
			// Corruption policy (see ReplayEach): stop replay at the
			// first record that fails to decode and treat everything
			// from here on as the corrupt tail (Open truncates to
			// goodSize). The CRC passed, so this is an
			// encoder/decoder mismatch rather than torn bytes; losing
			// the tail beats refusing to open.
			return goodSize, nil
		}
		if err := fn(rec); err != nil {
			return goodSize, err
		}
		decoded++
		off += int64(headerSize) + int64(length)
		goodSize += int64(headerSize) + int64(length)
	}
}

// Replay materializes the log as a slice of records: ReplayEach
// collected whole. Kept for tests and Verify.
func Replay(path string, cfg *encrypt.Config) (recs []Record, goodSize int64, err error) {
	goodSize, err = ReplayEach(path, cfg, func(rec Record) error {
		recs = append(recs, rec)
		return nil
	})
	return recs, goodSize, err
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
	v4 := n&walV4Flag != 0
	n &^= walV4Flag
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
		if v4 {
			if len(p) < 8 {
				return Record{}, errors.New("short entry write time")
			}
			e.WriteTime = int64(binary.LittleEndian.Uint64(p))
			p = p[8:]
		}
		e.Seq = seq
		rec.Entries = append(rec.Entries, e)
	}
	return rec, nil
}

// Rename rotates the file path (kept for future segmented WAL).
func SegmentPath(dir string) string { return filepath.Join(dir, "wal.log") }
