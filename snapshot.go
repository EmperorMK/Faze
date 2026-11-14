package faze

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/memtable"
	"gitlab.com/emperormk01/faze/internal/vlog"
)

// Snapshot pins a read view at a fixed sequence number. Hold it while
// iterating to keep compaction from garbage-collecting versions you can
// still see. Release it as soon as you are done.
type Snapshot struct {
	db   *DB
	seq  uint64
	once sync.Once
}

// Seq returns the snapshot's read sequence.
func (s *Snapshot) Seq() uint64 { return s.seq }

// Get reads a key as of the snapshot.
func (s *Snapshot) Get(key []byte) ([]byte, error) {
	e, ok, err := s.db.getEntry(key, s.seq)
	if err != nil {
		return nil, err
	}
	if !ok || e.IsTomb() {
		return nil, ErrNotFound
	}
	return e.Value, nil
}

// Scan lists live entries in [start, end] as of the snapshot.
func (s *Snapshot) Scan(start, end []byte) ([]core.Entry, error) {
	return s.db.scanRange(context.Background(), start, end, s.seq)
}

// Release unpins the snapshot, allowing compaction to reclaim versions
// older than it.
func (s *Snapshot) Release() {
	s.once.Do(func() {
		s.db.snapMu.Lock()
		defer s.db.snapMu.Unlock()
		for i, x := range s.db.snaps {
			if x == s.seq {
				s.db.snaps = append(s.db.snaps[:i], s.db.snaps[i+1:]...)
				return
			}
		}
	})
}

// NewSnapshot pins a snapshot at the current visible sequence.
func (d *DB) NewSnapshot() *Snapshot {
	d.snapMu.Lock()
	defer d.snapMu.Unlock()
	seq := d.visibleSeq.Load()
	s := &Snapshot{db: d, seq: seq}
	d.snaps = append(d.snaps, seq)
	return s
}

// minActiveSeq returns the oldest active snapshot sequence, or the
// current visible sequence when none are open.
func (d *DB) minActiveSeq() uint64 {
	d.snapMu.Lock()
	defer d.snapMu.Unlock()
	min := d.visibleSeq.Load()
	for _, s := range d.snaps {
		if s < min {
			min = s
		}
	}
	return min
}

// compactMu serializes compaction runs.
func (d *DB) compactMu() { d.compactLock.Lock() }
func (d *DB) compactUn() { d.compactLock.Unlock() }

// Backup copies a consistent point-in-time image of the database into
// dstDir. It drains the memtables first so the backup is pure SSTables
// plus a manifest, then copies every referenced file.
func (d *DB) Backup(dstDir string) error {
	if err := os.MkdirAll(dstDir, 0o755); err != nil {
		return err
	}
	// Block compaction for the whole backup so no SST file disappears
	// between listing and copying.
	d.compactLock.Lock()
	defer d.compactLock.Unlock()
	d.flushOldest() // drain immutable memtables
	// Rotate and flush the live memtable too: the backup then needs no WAL.
	d.mu.Lock()
	d.imms = append([]*memtable.Memtable{d.mem}, d.imms...)
	d.mem = memtable.New()
	d.mu.Unlock()
	d.flushOldest()
	d.mu.RLock()
	files := make([]string, 0, 16)
	for _, fs := range d.levels {
		files = append(files, fs...)
	}
	maxSeq := d.manifest.MaxSeq
	lvCopy := cloneLevels(d.levels)
	d.mu.RUnlock()
	for _, f := range files {
		src, err := os.Open(filepath.Join(d.opts.Dir, f))
		if err != nil {
			return err
		}
		dst, err := os.Create(filepath.Join(dstDir, f))
		if err != nil {
			src.Close()
			return err
		}
		if _, err := io.Copy(dst, src); err != nil {
			src.Close()
			dst.Close()
			return err
		}
		if err := dst.Sync(); err != nil {
			src.Close()
			dst.Close()
			return err
		}
		src.Close()
		dst.Close()
	}
	// Value log files ride along byte for byte; the backup manifest
	// carries the reference counts so a restore knows what is live.
	if d.vlog != nil {
		for fid := range d.vlog.Files() {
			name := vlog.FileName(fid)
			src, err := os.Open(filepath.Join(d.opts.Dir, name))
			if err != nil {
				return err
			}
			dst, err := os.Create(filepath.Join(dstDir, name))
			if err != nil {
				src.Close()
				return err
			}
			if _, err := io.Copy(dst, src); err != nil {
				src.Close()
				dst.Close()
				return err
			}
			src.Close()
			dst.Close()
		}
	}
	bm := &manifest{Version: 1, NextFileID: 0, Levels: lvCopy, MaxSeq: maxSeq}
	if d.vlog != nil {
		bm.VlogLive = d.manifestVlogLive()
	}
	// The backup carries the same encryption as the source: its SST/WAL
	// files are byte copies, so its manifest must be readable under the
	// same key (plaintext when the source is plaintext).
	return writeManifest(dstDir, bm, d.enc)
}

// Restore copies a backup directory into a fresh database directory and
// opens it.
func Restore(backupDir, dbDir string, opts Options) (*DB, error) {
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		return nil, err
	}
	ents, err := os.ReadDir(backupDir)
	if err != nil {
		return nil, err
	}
	for _, e := range ents {
		if e.IsDir() {
			return nil, fmt.Errorf("faze: unexpected dir in backup: %s", e.Name())
		}
		src, err := os.Open(filepath.Join(backupDir, e.Name()))
		if err != nil {
			return nil, err
		}
		dst, err := os.Create(filepath.Join(dbDir, e.Name()))
		if err != nil {
			src.Close()
			return nil, err
		}
		// Stream the copy instead of reading whole files into
		// memory: a backup can hold SSTs far larger than the heap.
		if _, err := io.Copy(dst, src); err != nil {
			src.Close()
			dst.Close()
			return nil, err
		}
		if err := src.Close(); err != nil {
			dst.Close()
			return nil, err
		}
		if err := dst.Close(); err != nil {
			return nil, err
		}
	}
	opts.Dir = dbDir
	return Open(opts)
}

// getEntryBelow resolves a key across SST levels only (no memtables).
func (d *DB) getEntryBelow(key []byte, at uint64) (core.Entry, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var releases []*readerEntry
	defer func() { runReleases(releases) }()
	files := append([]string(nil), d.levels[0]...)
	sortFilesDesc(files)
	for _, f := range files {
		r, release, err := d.reader(f)
		if err != nil {
			continue
		}
		releases = append(releases, release)
		if e, ok, _ := r.Get(key, at); ok {
			de, derr := d.derefVLog(derefCopy(e))
			return de, true, derr // owned bytes; the borrow dies here
		}
	}
	for lv := 1; lv < len(d.levels); lv++ {
		for _, f := range d.levels[lv] {
			r, release, err := d.reader(f)
			if err != nil {
				continue
			}
			releases = append(releases, release)
			if e, ok, _ := r.Get(key, at); ok {
				de, derr := d.derefVLog(derefCopy(e))
				return de, true, derr // owned bytes; the borrow dies here
			}
		}
	}
	return core.Entry{}, false, nil
}

func sortFilesDesc(files []string) {
	for i := 1; i < len(files); i++ {
		for j := i; j > 0 && files[j] > files[j-1]; j-- {
			files[j], files[j-1] = files[j-1], files[j]
		}
	}
}

func cloneLevels(l [][]string) [][]string {
	out := make([][]string, len(l))
	for i, f := range l {
		out[i] = append([]string(nil), f...)
	}
	return out
}
