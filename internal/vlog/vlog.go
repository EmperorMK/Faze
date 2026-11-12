// Package vlog implements the value log: an append-only log of large
// values that lives beside the LSM tree. A value at or above the
// engine's value-log threshold is written here exactly once, straight
// from the caller's memory (one write syscall, no staging copy); the
// memtable and SSTables carry a 16-byte pointer instead of the bytes.
// Reads pread the payload and verify its checksum before the bytes are
// handed out. Files roll over at MaxFileBytes, so a file whose every
// record has become unreferenced can be deleted whole.
package vlog

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

const (
	// frameHdrSize is the per-frame header: crc32 of the payload as
	// stored (4 bytes) plus the stored payload length (4 bytes).
	frameHdrSize = 8
	// MaxFileBytes caps one log file, kept small on purpose: a value's
	// bytes linger in the file they landed in until every reference to
	// them dies, and a small cap bounds how many dead bytes a file can
	// hold at once. At this size the log rolls to the next file id, so
	// a drained file is removed whole rather than rewritten.
	MaxFileBytes int64 = 32 << 20
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// ErrBusy marks a deletion deferred because a read still borrows the
// file; the caller retries later.
var ErrBusy = errors.New("value log file busy")

func fileName(fid uint32) string { return FileName(fid) }

// FileName is the on-disk name of value-log file fid.
func FileName(fid uint32) string { return fmt.Sprintf("vlog-%06d.log", fid) }

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

// fileState is one open log file: fd, cipher (nil = plaintext), header
// length (0 for plaintext, the sealed header for encrypted files), and
// the validated byte size (recovery truncates torn tails before this
// is set).
type fileState struct {
	f       *os.File
	fc      *encrypt.FileCipher
	hdrLen  int64
	size    int64
	borrows int // in-flight reads (guarded by Log.mu)
}

// Log is the value log of one database directory.
type Log struct {
	dir     string
	maxFile int64
	cfg     *encrypt.Config
	mu      sync.Mutex
	files   map[uint32]*fileState
	cur     uint32 // active append file (0 = none yet)
	nextID  uint32 // next file id to create
}

// Open recovers the log: every existing file is opened, its frame chain
// is validated header-by-header, and a torn tail (the mark of a kill
// between the value write and the WAL record that references it) is
// truncated. An empty directory yields an empty log; the first append
// creates file 1. Payload checksums are verified lazily at read time,
// so recovery reads only the 8-byte headers.
func Open(dir string, cfg *encrypt.Config) (*Log, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var ids []uint32
	for _, e := range entries {
		name := e.Name()
		if !strings.HasPrefix(name, "vlog-") || !strings.HasSuffix(name, ".log") {
			continue
		}
		id, perr := strconv.ParseUint(strings.TrimSuffix(strings.TrimPrefix(name, "vlog-"), ".log"), 10, 32)
		if perr != nil {
			return nil, fmt.Errorf("faze: vlog: unrecognized file %s", name)
		}
		ids = append(ids, uint32(id))
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	l := &Log{dir: dir, maxFile: MaxFileBytes, cfg: cfg, files: make(map[uint32]*fileState), nextID: 1}
	for _, id := range ids {
		st, err := l.openFile(id)
		if err != nil {
			l.Close()
			return nil, err
		}
		if err := l.validate(st); err != nil {
			st.f.Close()
			l.Close()
			return nil, fmt.Errorf("faze: vlog file %d: %w", id, err)
		}
		l.files[id] = st
	}
	if len(ids) > 0 {
		l.cur = ids[len(ids)-1]
		l.nextID = l.cur + 1
	}
	return l, nil
}

func (l *Log) openFile(fid uint32) (*fileState, error) {
	path := filepath.Join(l.dir, fileName(fid))
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, err
	}
	st := &fileState{f: f}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	st.size = info.Size()
	if st.size > 0 {
		prefix := make([]byte, 16)
		if _, err := f.ReadAt(prefix, 0); err != nil {
			f.Close()
			return nil, err
		}
		if !encrypt.IsEncrypted(prefix) {
			return st, nil
		}
		if l.cfg == nil {
			f.Close()
			return nil, fmt.Errorf("vlog %s: %w", path, encrypt.ErrEncrypted)
		}
		hl, err := encrypt.HeaderLen(prefix)
		if err != nil {
			f.Close()
			return nil, err
		}
		hdr := make([]byte, hl)
		if _, err := f.ReadAt(hdr, 0); err != nil {
			f.Close()
			return nil, err
		}
		fc, err := l.cfg.OpenFile(hdr, encrypt.ScopeVLog)
		if err != nil {
			f.Close()
			return nil, err
		}
		st.fc, st.hdrLen = fc, int64(hl)
	} else if l.cfg != nil {
		fc, hdr, err := l.cfg.NewFile(encrypt.ScopeVLog)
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
		st.fc, st.hdrLen, st.size = fc, int64(len(hdr)), int64(len(hdr))
	}
	return st, nil
}

// validate walks the frame chain from the end of the file header and
// truncates any torn tail. Only headers are read; payload checksums
// are verified at read time, where a corrupt frame fails loudly.
func (l *Log) validate(st *fileState) error {
	off := st.hdrLen
	for {
		var hdr [frameHdrSize]byte
		n, _ := st.f.ReadAt(hdr[:], off)
		if n < frameHdrSize {
			break // clean end or torn header
		}
		plen := int64(binary.LittleEndian.Uint32(hdr[4:8]))
		if off+frameHdrSize+plen > st.size {
			break // torn frame
		}
		off += frameHdrSize + plen
	}
	if off < st.size {
		if err := st.f.Truncate(off); err != nil {
			return err
		}
		if err := st.f.Sync(); err != nil {
			return err
		}
		st.size = off
	}
	return nil
}

// Append writes one value and returns its pointer. Plaintext bytes go
// to disk in one Write straight from the caller's memory; the
// encrypted path seals first (one staging copy). The file is synced
// before Append returns, so a later crash can lose the record but any
// WAL record that survives references bytes that are already durable.
func (l *Log) Append(value []byte) (core.VLogPtr, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	st := l.files[l.cur]
	if st == nil || st.size >= l.maxFile {
		if err := l.rollLocked(); err != nil {
			return core.VLogPtr{}, err
		}
		st = l.files[l.cur]
	}
	off := st.size
	fid := l.cur
	payload := value
	if st.fc != nil {
		payload = st.fc.Seal(value, encrypt.RecordAAD(uint64(off)))
	}
	hdr := make([]byte, frameHdrSize)
	binary.LittleEndian.PutUint32(hdr[0:4], crc32.Checksum(payload, crcTable))
	binary.LittleEndian.PutUint32(hdr[4:8], uint32(len(payload)))
	if _, err := st.f.Write(hdr); err != nil {
		return core.VLogPtr{}, l.appendFailed(st, off, err)
	}
	if _, err := st.f.Write(payload); err != nil {
		return core.VLogPtr{}, l.appendFailed(st, off, err)
	}
	if err := st.f.Sync(); err != nil {
		return core.VLogPtr{}, l.appendFailed(st, off, err)
	}
	st.size = off + frameHdrSize + int64(len(payload))
	if st.size >= l.maxFile {
		// Roll for the next append; this record is already durable.
		_ = l.rollLocked()
	}
	return core.VLogPtr{FID: fid, Off: uint64(off), Len: uint32(len(value))}, nil
}

func (l *Log) appendFailed(st *fileState, off int64, err error) error {
	_ = st.f.Truncate(off)
	_ = st.f.Sync()
	return fmt.Errorf("faze: vlog append: %w", err)
}

func (l *Log) rollLocked() error {
	st, err := l.openFile(l.nextID)
	if err != nil {
		return fmt.Errorf("faze: vlog roll: %w", err)
	}
	l.files[l.nextID] = st
	l.cur = l.nextID
	l.nextID++
	return nil
}

// Read returns the value bytes for a pointer, owned by the caller. The
// stored payload's checksum is verified before the value is handed
// out; a corrupt frame fails loudly instead of returning wrong bytes.
func (l *Log) Read(p core.VLogPtr) ([]byte, error) {
	l.mu.Lock()
	st := l.files[p.FID]
	if st != nil {
		st.borrows++
	}
	l.mu.Unlock()
	if st == nil {
		return nil, fmt.Errorf("faze: vlog: file %d is gone", p.FID)
	}
	defer func() {
		l.mu.Lock()
		st.borrows--
		l.mu.Unlock()
	}()
	var hdr [frameHdrSize]byte
	if _, err := st.f.ReadAt(hdr[:], int64(p.Off)); err != nil {
		return nil, fmt.Errorf("faze: vlog read %d@%d: %w", p.FID, p.Off, err)
	}
	plen := binary.LittleEndian.Uint32(hdr[4:8])
	buf := make([]byte, plen)
	if _, err := st.f.ReadAt(buf, int64(p.Off)+frameHdrSize); err != nil {
		return nil, fmt.Errorf("faze: vlog read %d@%d: %w", p.FID, p.Off, err)
	}
	if crc32.Checksum(buf, crcTable) != binary.LittleEndian.Uint32(hdr[0:4]) {
		return nil, fmt.Errorf("faze: vlog read %d@%d: %w", p.FID, p.Off, core.ErrCorrupt)
	}
	if st.fc != nil {
		plain, err := st.fc.Open(buf, encrypt.RecordAAD(p.Off))
		if err != nil {
			return nil, fmt.Errorf("faze: vlog read %d@%d: %w", p.FID, p.Off, err)
		}
		buf = plain
	}
	if int64(len(buf)) != int64(p.Len) {
		return nil, fmt.Errorf("faze: vlog read %d@%d: %w", p.FID, p.Off, core.ErrCorrupt)
	}
	return buf, nil
}

// Active returns the file id appends currently land in.
func (l *Log) Active() uint32 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.cur
}

// Files reports each open file's validated byte size.
func (l *Log) Files() map[uint32]int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := make(map[uint32]int64, len(l.files))
	for id, st := range l.files {
		out[id] = st.size
	}
	return out
}

// Delete removes a drained file (its every record unreferenced). The
// active file is never deleted: appends would only recreate it.
func (l *Log) Delete(fid uint32) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if fid == l.cur {
		return fmt.Errorf("faze: vlog: refusing to delete active file %d", fid)
	}
	st := l.files[fid]
	if st == nil {
		return nil
	}
	if st.borrows > 0 {
		return ErrBusy
	}
	delete(l.files, fid)
	st.f.Close()
	if err := os.Remove(filepath.Join(l.dir, fileName(fid))); err != nil && !os.IsNotExist(err) {
		return err
	}
	return syncDir(l.dir)
}

// Close releases every open file. The files themselves stay on disk.
func (l *Log) Close() {
	l.mu.Lock()
	defer l.mu.Unlock()
	for id, st := range l.files {
		st.f.Close()
		delete(l.files, id)
	}
}
