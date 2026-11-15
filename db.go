// Package faze implements Faze, a small LSM-tree key/value engine with
// WAL-backed crash recovery, MVCC transactions and leveled compaction.
package faze

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
	"gitlab.com/emperormk01/faze/internal/memtable"
	"gitlab.com/emperormk01/faze/internal/sst"
	"gitlab.com/emperormk01/faze/internal/vlog"
	"gitlab.com/emperormk01/faze/internal/wal"
)

// Options configures a database.
type Options struct {
	Dir          string // data directory (created if missing)
	MemTableSize int64  // flush threshold in bytes (default 4 MiB)
	// NoSync keeps commits in the async write queue instead of waiting
	// write+fdatasync, shared across concurrent writers (group commit).
	// for a write+fdatasync per commit: bytes are written every 50ms or
	// flushed continuously but a process kill can lose the last few
	// milliseconds of them. Pair it with WALBufferKB to trade a larger
	// loss window for far fewer write syscalls.
	// when the buffer fills, and a crash can lose the last few commits.
	// The default (false) is durable: every commit returns only after
	// its write+fdatasync.
	NoSync bool // skip the per-commit fdatasync (default false = durable)
	// GroupCommitDelay holds a durable commit's fdatasync this long when
	// other writers are already waiting, so they share one fsync instead
	// of each paying its own. Costs latency, buys concurrent throughput.
	GroupCommitDelay time.Duration
	// Logger receives operational notices (recovery events, compaction
	// runs); nil means quiet.
	Logger      Logger
	WALBufferKB int   // buffered WAL (sync off): flush at N KB or 50ms; 0 = write every commit
	BlockSize   int   // SST data block size (default 4 KiB)
	L0Trigger   int   // L0 files before L0->L1 compaction (default 4)
	LevelRatio  int   // files per level before it compacts down (default 4)
	MaxLevel    int   // number of levels; bottom = L(MaxLevel-1) (default 5)
	SSTMaxSize  int64 // target size for non-L0 SSTs (default 16 MiB)
	// Encryption enables at-rest encryption: every WAL, SST and the
	// manifest is sealed with AES-256-GCM under a per-file data key
	// wrapped by this master key (README, Encryption at rest). The key
	// never touches disk. Existing plaintext files stay plaintext until
	// rewritten (new files honor this setting); a database written
	// encrypted refuses to open without the same key (ErrEncrypted,
	// ErrWrongKey). nil means plaintext.
	Encryption *encrypt.Config
	// Retention rules the engine enforces for you (see RetentionRule).
	// Each rule expires keys by age and/or caps how many are kept per
	// group; a background sweeper runs the rules every
	// RetentionInterval and compaction enforces the age part as it
	// merges. Empty means no retention.
	Retention         []RetentionRule
	RetentionInterval time.Duration // sweeper period (default 5m)
	// MaxBatchEntries caps one DeleteRange commit: a large sweep is a
	// series of commits of this many tombstones, not one giant write.
	MaxBatchEntries int
	// MaxCompactionPasses is how many level compactions one nudge may
	// run back to back, so an L0 storm drains down the levels instead
	// of moving one level per nudge.
	MaxCompactionPasses int
	// ReaderCacheBytes bounds each open SST reader's data-block
	// cache. Readers serve blocks by pread through this cache
	// instead of mapping whole files, so an open reader pins a few
	// MB of memory, not its file's size. 0 or less = default (4 MiB
	// per reader). Readers the DB opens itself use BlockCacheBytes
	// instead; this knob stays for code that opens readers directly.
	ReaderCacheBytes int64
	// BlockCacheBytes bounds the ONE DB-wide shared cache of crc-
	// verified SST data blocks. Every reader the DB opens serves
	// blocks from this shared pool instead of a private per-reader
	// cache, so 100 open files share one bounded pool instead of 100
	// x ReaderCacheBytes. 0 means the default (32 MiB); a negative
	// value disables the shared pool (readers fall back to private
	// per-reader caches).
	BlockCacheBytes int64
	// MaxOpenReaders caps how many SST readers stay cached open.
	// Past the cap the least recently used unborrowed reader is
	// closed; its file is reopened on demand (at the cost of
	// re-reading its index and bloom filter). Readers mid-iteration
	// are never evicted. 0 means the default (512); a negative value
	// disables the cap.
	MaxOpenReaders int
	// Streams: Append/ReadTurns/SetHead write per-turn records the
	// engine reclaims itself. StreamTurns caps how many turns one
	// stream keeps (default 200) and StreamMaxAge expires turns older
	// than this (default 30 days); 0 means the default and a negative
	// value disables that cap. Heads never expire.
	StreamTurns  int
	StreamMaxAge time.Duration
	// ReturnMemoryBytes: deprecated. It drove the old flush hook that
	// forced a full stop-the-world GC (FreeOSMemory) every so many
	// flushed bytes; memory hand-back now runs through MemoryLimitBytes
	// instead, which lets the runtime manage it without forced
	// collections. The field is still accepted but has no effect.
	ReturnMemoryBytes int64
	// MemoryLimitBytes: a soft ceiling (Go's GOMEMLIMIT) on the memory
	// the Go runtime keeps: as total runtime memory approaches the
	// limit, GC runs more often and freed spans are handed back to the
	// OS, so resident memory tracks the working set without forced
	// stop-the-world collections. It is process-wide: it also bounds
	// the rest of a host application's Go heap. 0 means disabled (the
	// runtime's own default applies); a negative value also means
	// disabled.
	MemoryLimitBytes int64
	// ValueLogThreshold: values of this many bytes or more are written
	// to the value log (an append-only file beside the LSM tree) and
	// the memtable and SSTables carry a 16-byte pointer instead of the
	// bytes, so a huge value never parks in heap memory. Reads take
	// one extra pread. The setting must stay consistent across opens
	// of the same store: a store holding value-log records needs the
	// log present to read them. 0 means the default (4 MiB); a
	// negative value disables the log entirely.
	ValueLogThreshold int64
}

func (o *Options) fill() {
	if o.MemTableSize <= 0 {
		o.MemTableSize = 2 << 20 // 2 MiB (accurate arena accounting; max ~6 MiB with the flush backlog)
	}
	if o.BlockSize <= 0 {
		o.BlockSize = 4096
	}
	if o.L0Trigger <= 0 {
		o.L0Trigger = 4
	}
	if o.LevelRatio <= 0 {
		o.LevelRatio = 4
	}
	if o.MaxLevel <= 0 {
		o.MaxLevel = 5
	}
	if o.SSTMaxSize <= 0 {
		o.SSTMaxSize = 16 << 20
	}
	if o.RetentionInterval <= 0 {
		o.RetentionInterval = 5 * time.Minute
	}
	if o.StreamTurns == 0 {
		o.StreamTurns = 200
	}
	if o.StreamMaxAge == 0 {
		o.StreamMaxAge = 30 * 24 * time.Hour
	}
	if o.MemoryLimitBytes < 0 {
		o.MemoryLimitBytes = 0
	}
	if o.BlockCacheBytes == 0 {
		o.BlockCacheBytes = 2 << 20
	}
	if o.MaxOpenReaders == 0 {
		o.MaxOpenReaders = 64
	}
	if o.ValueLogThreshold == 0 {
		o.ValueLogThreshold = 4 << 20
	}
	if o.MaxBatchEntries <= 0 {
		o.MaxBatchEntries = 10000
	}
	if o.MaxCompactionPasses <= 0 {
		o.MaxCompactionPasses = 8
	}
	if o.ReaderCacheBytes <= 0 {
		o.ReaderCacheBytes = 4 << 20
	}
}

// Logger receives operational notices such as recovery events and
// compaction runs. A nil Logger means quiet.
type Logger interface {
	Printf(format string, args ...any)
}

// logf emits an operational notice when a Logger is configured.
func (d *DB) logf(format string, args ...any) {
	if d.opts.Logger != nil {
		d.opts.Logger.Printf("faze: "+format, args...)
	}
}

// DB is the engine handle.
type DB struct {
	opts Options
	mu   sync.RWMutex // guards mem, imms, levels, readers
	mem  *memtable.Memtable
	imms []*memtable.Memtable // rotated, waiting to flush (newest first)

	levels      [][]string                  // file names per level (levels[0] = L0)
	sortedViews []atomic.Pointer[levelView] // levels 1+: published first-key-sorted views
	sortedGen   []int64                     // bumped on every level mutation (atomic access)
	readers     map[string]*readerEntry
	readerCount atomic.Int64    // len(readers), so release() can check the cap lock-free
	blockCache  *sst.Cache      // shared data-block pool every reader serves from
	readerClock atomic.Int64    // LRU tick for open-reader eviction
	enc         *encrypt.Config // at-rest encryption; nil = plaintext
	readerMu    sync.RWMutex
	lockFile    *os.File // flock on the data dir: one writer process at a time
	manifest    *manifest
	wal         *wal.WAL

	seq            atomic.Uint64     // next seq to assign
	visibleSeq     atomic.Uint64     // highest applied seq; reads see this
	commitMu       sync.Mutex        // serializes commits and conflict checks
	applying       atomic.Int64      // commits between sequence claim and apply completion; Recover drains these
	compactLock    sync.Mutex        // serializes compaction runs
	fileID         atomic.Uint64     // last SST file id issued
	conflicts      map[string]uint64 // key -> last commit seq
	conflictMaxSeq uint64            // highest seq claimed since the last full map drop
	pruneMinSnap   uint64            // minActiveSeq at the last prune pass
	pruneNextLen   int               // prune again once len(conflicts) passes this
	conflictPeak   int               // live-set peak since the last map rebuild
	snapMu         sync.Mutex
	snaps          []uint64     // active snapshot read seqs
	tombCount      atomic.Int64 // tombstones written minus ones compaction dropped
	tombBytes      atomic.Int64 // their key+value bytes
	sweepStop      chan struct{}
	sweepWG        sync.WaitGroup
	streamSeen     atomic.Bool      // this store holds (or once held) stream records
	vlog           *vlog.Log        // value log; nil when the threshold is negative
	vlogLive       map[uint32]int64 // referenced vlog bytes per file id (d.mu)
	memVlogRef     int64            // vlog bytes referenced by the live memtable (d.mu)
	flushMu        sync.Mutex
	compactCh      chan struct{}
	compactStop    chan struct{}
	compactWG      sync.WaitGroup
	flushCh        chan struct{} // signals the background flusher (buffered 1)
	flushStop      chan struct{}
	flushWG        sync.WaitGroup
	closed         atomic.Bool
}

// Open opens or recovers the database at opts.Dir.
func Open(opts Options) (*DB, error) {
	opts.fill()
	// A marker file means a previous open wrote stream records; the
	// sweeper then walks for them from the start.
	var streamsBeforeOpen bool
	if err := os.MkdirAll(opts.Dir, 0o755); err != nil {
		return nil, err
	}
	m, err := readManifest(opts.Dir, opts.Encryption)
	if err != nil {
		return nil, fmt.Errorf("faze: manifest: %w", err)
	}
	if len(m.Levels) < opts.MaxLevel {
		levels := make([][]string, opts.MaxLevel)
		copy(levels, m.Levels)
		m.Levels = levels
	}
	if _, err := os.Stat(filepath.Join(opts.Dir, streamMarkerFile)); err == nil {
		streamsBeforeOpen = true
	}
	d := &DB{
		opts:        opts,
		enc:         opts.Encryption,
		manifest:    m,
		levels:      m.Levels,
		sortedViews: make([]atomic.Pointer[levelView], len(m.Levels)),
		sortedGen:   make([]int64, len(m.Levels)),
		readers:     make(map[string]*readerEntry),
		blockCache:  sst.NewCache(opts.BlockCacheBytes),
		conflicts:   make(map[string]uint64),
		compactCh:   make(chan struct{}, 1),
		compactStop: make(chan struct{}),
		flushCh:     make(chan struct{}, 1),
		flushStop:   make(chan struct{}),
		sweepStop:   make(chan struct{}),
	}
	if streamsBeforeOpen {
		d.streamSeen.Store(true)
	}
	if opts.MemoryLimitBytes > 0 {
		// The soft limit is process-wide; honor an explicit option and
		// leave the runtime's own default alone otherwise.
		debug.SetMemoryLimit(opts.MemoryLimitBytes)
	}
	// Exclusive lock on the data directory: a second process opening the
	// same dir is refused instead of corrupting it (boltdb discipline).
	lf, err := os.OpenFile(filepath.Join(opts.Dir, "LOCK"), os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("faze: lock: %w", err)
	}
	// POSIX record locks: another PROCESS is refused, but a second open
	// inside this process succeeds (crash-recovery reopens work), and the
	// OS drops the lock if the process dies.
	if err := fcntlLock(lf, syscall.F_WRLCK); err != nil {
		lf.Close()
		return nil, fmt.Errorf("faze: %s: %w", opts.Dir, ErrLocked)
	}
	d.lockFile = lf

	// Value log: opened whenever the threshold separates values, or the
	// store already holds value-log files (a store written with the log
	// must always find it, whatever this open's threshold says).
	vlogThresholdOn := opts.ValueLogThreshold > 0
	if vlogThresholdOn || dirHasVlogFiles(opts.Dir) {
		vl, err := vlog.Open(opts.Dir, opts.Encryption)
		if err != nil {
			return nil, fmt.Errorf("faze: vlog: %w", err)
		}
		d.vlog = vl
		d.vlogLive = make(map[uint32]int64, len(m.VlogLive))
		for k, live := range m.VlogLive {
			if fid, perr := strconv.ParseUint(k, 10, 32); perr == nil {
				d.vlogLive[uint32(fid)] = live
			}
		}
	}

	// Verify every listed SST exists (missing file = corrupted manifest).
	for lv, files := range d.levels {
		for _, f := range files {
			if _, err := os.Stat(filepath.Join(opts.Dir, f)); err != nil {
				return nil, fmt.Errorf("faze: level %d file %s: %w", lv, f, err)
			}
		}
	}

	// Recovery: replay the WAL into a fresh memtable. The log is
	// streamed record by record, so a large one never materializes in
	// RAM during startup.
	walPath := wal.SegmentPath(opts.Dir)
	d.mem = memtable.New()
	maxSeq := m.MaxSeq
	good, err := wal.ReplayEach(walPath, opts.Encryption, func(r wal.Record) error {
		for _, e := range r.Entries {
			if e.Kind == core.KindVPut && len(e.Value) == 16 {
				p := core.ParseVPtr(e.Value)
				if d.vlogLive == nil {
					d.vlogLive = make(map[uint32]int64)
				}
				d.vlogLive[p.FID] += int64(p.Len)
				d.memVlogRef += int64(p.Len)
			}
			d.mem.Put(e)
		}
		if r.Seq > maxSeq {
			maxSeq = r.Seq
		}
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("faze: wal replay: %w", err)
	}
	if good < walSize(walPath) {
		if err := wal.TruncateTo(walPath, good); err != nil {
			return nil, fmt.Errorf("faze: wal truncate: %w", err)
		}
	}
	d.logf("recovery: wal corrupt tail truncated to %d bytes", good)
	w, err := wal.Open(walPath, !opts.NoSync, opts.Encryption)
	if opts.GroupCommitDelay > 0 {
		w.SetGroupCommitDelay(opts.GroupCommitDelay)
	}
	if err == nil && opts.WALBufferKB > 0 {
		w.SetFlushThreshold(int64(opts.WALBufferKB) << 10)
	}
	if err != nil {
		return nil, err
	}
	if err := syncDir(opts.Dir); err != nil {
		return nil, err
	}
	d.wal = w
	d.seq.Store(maxSeq + 1)
	d.visibleSeq.Store(maxSeq)
	d.manifest.MaxSeq = maxSeq
	d.manifest.Levels = d.levels
	d.fileID.Store(m.NextFileID)

	// Reclaim the debris of earlier crashes before anything runs: a flush
	// or compaction the process died in leaves .sst files the manifest
	// never lists, and a compaction that died between its manifest commit
	// and the unlink loop in compact() leaves retired tables behind. See
	// sweepOrphans. Must run before the compaction loop and any reader.
	d.sweepOrphans()
	d.dropEmptySSTs()

	// The sweeper always runs; it only does work when retention rules
	// exist or this store has stream records (the marker file names
	// streams written by a previous open).
	d.sweepWG.Add(1)
	go d.retentionLoop()
	d.compactWG.Add(1)
	go d.compactionLoop()
	d.flushWG.Add(1)
	go d.flushLoop()
	return d, nil
}

// dirHasVlogFiles reports whether the directory holds any value-log
// file (a store written with the log must find it on the next open).
func dirHasVlogFiles(dir string) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return false
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, "vlog-") && strings.HasSuffix(name, ".log") {
			return true
		}
	}
	return false
}

func walSize(path string) int64 {
	st, err := os.Stat(path)
	if err != nil {
		return 0
	}
	return st.Size()
}

// Close flushes, stops the compaction worker and closes files.
func (d *DB) Close() error {
	if !d.closed.CompareAndSwap(false, true) {
		return nil
	}
	if d.sweepStop != nil {
		close(d.sweepStop)
		d.sweepWG.Wait()
	}
	close(d.flushStop)
	d.flushWG.Wait()
	// A clean close settles the flush backlog the synchronous path used
	// to settle inside Put: drain whatever the background flusher has
	// not reached yet (the WAL covers it either way, but reopening
	// should not have to replay a full backlog), then run one final
	// compaction pass synchronously so nothing lands uncompacted.
	d.flushOldest()
	close(d.compactStop)
	d.compactWG.Wait()
	d.runCompaction()
	d.mu.Lock()
	defer d.mu.Unlock()
	var firstErr error
	d.readerMu.RLock()
	for _, e := range d.readers {
		if err := e.r.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	d.readerMu.RUnlock()
	d.readerMu.Lock()
	d.readers = make(map[string]*readerEntry)
	d.readerCount.Store(0)
	d.readerMu.Unlock()
	if d.lockFile != nil {
		_ = fcntlLock(d.lockFile, syscall.F_UNLCK)
		d.lockFile.Close()
		d.lockFile = nil
	}
	if err := d.wal.Close(); err != nil && firstErr == nil {
		firstErr = err
	}
	if d.vlog != nil {
		d.vlog.Close()
	}
	return firstErr
}

// Recover rebuilds in-memory state from the write-ahead log and hands
// the database a fresh log. It is the recovery an Open runs after a
// crash, runnable while the process stays up: the current WAL is closed
// (flushing any buffered records), its valid prefix is replayed into a
// fresh memtable, any torn or corrupted tail is truncated away, and the
// log reopens clean. Call it to clear a sticky WAL error without
// restarting the process, or any time the log should be rebuilt.
//
// In-flight writes are drained first; writes and flushes are then held
// for the duration and readers keep seeing the last consistent state.
// Sequence numbers are left alone, so nothing already written is
// renumbered. Returns ErrClosed after Close.
func (d *DB) Recover() error {
	if d.closed.Load() {
		return ErrClosed
	}
	d.commitMu.Lock()
	defer d.commitMu.Unlock()
	// Commits claim their sequence under commitMu and apply outside it;
	// no new apply can start while the lock is held, so this wait is
	// bounded by the writers already past their claim.
	for d.applying.Load() > 0 {
		runtime.Gosched()
	}
	d.flushMu.Lock()
	defer d.flushMu.Unlock()
	d.mu.Lock()
	defer d.mu.Unlock()

	// Close the current log first: it flushes buffered records so the
	// replay below sees them. Its error is expected here (a sticky WAL
	// error is often the reason Recover was called); the replay, not
	// the close, decides what survives.
	_ = d.wal.Close()

	walPath := wal.SegmentPath(d.opts.Dir)
	mem := memtable.New()
	n := 0
	good, err := wal.ReplayEach(walPath, d.opts.Encryption, func(r wal.Record) error {
		n++
		for _, e := range r.Entries {
			mem.Put(e)
		}
		return nil
	})
	if err != nil {
		return fmt.Errorf("faze: wal replay: %w", err)
	}
	if good < walSize(walPath) {
		if err := wal.TruncateTo(walPath, good); err != nil {
			// Keep the database usable if the log can still be
			// reopened; the torn tail is cut again on the next
			// recover or restart.
			if w, oerr := d.reopenWAL(walPath); oerr == nil {
				d.wal = w
			}
			return fmt.Errorf("faze: wal truncate: %w", err)
		}
	}
	w, err := d.reopenWAL(walPath)
	if err != nil {
		return err
	}
	d.wal = w
	d.mem = mem
	d.logf("recover: %d wal records replayed, tail truncated to %d bytes", n, good)
	return nil
}

// reopenWAL opens a fresh log handle with the database's options.
// Callers hold d.mu and the write/flush barriers.
func (d *DB) reopenWAL(walPath string) (*wal.WAL, error) {
	w, err := wal.Open(walPath, !d.opts.NoSync, d.opts.Encryption)
	if err != nil {
		return nil, err
	}
	if d.opts.GroupCommitDelay > 0 {
		w.SetGroupCommitDelay(d.opts.GroupCommitDelay)
	}
	if d.opts.WALBufferKB > 0 {
		w.SetFlushThreshold(int64(d.opts.WALBufferKB) << 10)
	}
	return w, nil
}

// nextFileID returns a fresh SST file name (atomic; callable without
// holding d.mu).
func (d *DB) nextFileID() string {
	id := d.fileID.Add(1)
	return fmt.Sprintf("%08d.sst", id-1)
}

// sstNameRe matches faze's own SST file names (see nextFileID): a bare
// numeric id plus the .sst extension. Nothing else in the data dir
// (MANIFEST, WAL segments, LOCK) ever matches it.
var sstNameRe = regexp.MustCompile(`^[0-9]+\.sst$`)

// sweepOrphans deletes every .sst file the manifest does not reference.
// Unreferenced tables are unreachable by construction: MANIFEST is the
// single source of truth, and a file is only listed after it is fully
// written and synced. The orphans come from two kill windows: a flush or
// compaction whose output was never committed (truncated mid-write), and
// a compaction that died between its manifest commit and the unlink loop
// in compact(). Sweeping at Open() is safe: the exclusive LOCK is held,
// so no second process is writing, and no reader is open yet, so no mmap
// can pin a file being deleted.
func (d *DB) sweepOrphans() {
	live := make(map[string]bool)
	for _, files := range d.levels {
		for _, f := range files {
			live[f] = true
		}
	}
	entries, err := os.ReadDir(d.opts.Dir)
	if err != nil {
		fmt.Fprintf(os.Stderr, "faze: orphan sweep: read dir: %v\n", err)
		return
	}
	var (
		removed   int
		reclaimed int64
		maxID     uint64
	)
	for _, e := range entries {
		name := e.Name()
		if !sstNameRe.MatchString(name) {
			continue
		}
		if id, perr := strconv.ParseUint(strings.TrimSuffix(name, ".sst"), 10, 64); perr == nil && id > maxID {
			maxID = id
		}
		if live[name] {
			continue
		}
		var size int64
		if info, ierr := e.Info(); ierr == nil {
			size = info.Size()
		}
		if rerr := os.Remove(filepath.Join(d.opts.Dir, name)); rerr != nil {
			fmt.Fprintf(os.Stderr, "faze: orphan sweep: remove %s: %v\n", name, rerr)
			continue
		}
		removed++
		reclaimed += size
		if os.Getenv("FAZE_TRACE") != "" {
			fmt.Fprintf(os.Stderr, "faze: orphan sweep: removed %s (%d bytes)\n", name, size)
		}
	}
	if removed > 0 {
		fmt.Fprintf(os.Stderr, "faze: orphan sweep: removed %d file(s), %d MiB reclaimed\n", removed, reclaimed>>20)
		if serr := syncDir(d.opts.Dir); serr != nil {
			fmt.Fprintf(os.Stderr, "faze: orphan sweep: sync dir: %v\n", serr)
		}
	}
	// A killed flush can leave an orphan whose id is at or past
	// NextFileID: the counter lived in RAM and died with it. Fold the id
	// space forward so a new table can never reuse a name still on disk.
	if maxID+1 > d.manifest.NextFileID {
		d.fileID.Store(maxID + 1)
	}
}

// Put stores a value (auto-committed transaction).
func (d *DB) Put(key, value []byte) error {
	if d.closed.Load() {
		return ErrClosed
	}
	// Fast path: a single-key, write-only auto-commit skips the
	// transaction machinery (write-set sort, read-set collection,
	// registration) but keeps the exact commit semantics: conflict
	// validation, sequence assignment, the conflicts-map claim, WAL
	// append before memtable apply, and monotonic publication.
	readSeq := d.visibleSeq.Load()
	d.commitMu.Lock()
	if s, ok := d.conflicts[string(key)]; ok && s > readSeq {
		d.commitMu.Unlock()
		return ErrConflict
	}
	// Prune before claiming: the generational drop keys off
	// conflictMaxSeq, and bumping it to this commit's seq first made
	// that check unreachable (minSnap can never pass a seq claimed
	// this instant). Pruning here still sees only older claims.
	d.pruneConflicts()
	seq := d.seq.Add(1)
	d.conflicts[string(key)] = seq
	if seq > d.conflictMaxSeq {
		d.conflictMaxSeq = seq
	}
	d.applying.Add(1) // the apply (d.commit below) runs outside the lock; Recover waits for it
	d.commitMu.Unlock()
	// The arena memtable copies key and value into its own slabs
	// inside commit, which completes synchronously before Put
	// returns, so the caller may reuse both buffers the moment this
	// returns and no upfront copies are needed here. A value the
	// commit separates into the value log never reaches the memtable
	// as bytes at all: the record carries the 16-byte pointer.
	e := core.Entry{Key: key, Value: value, Seq: seq}
	if len(value) == 0 {
		e.Kind = core.KindTomb
	} else {
		e.Kind = core.KindPut
	}
	if err := d.commit([]core.Entry{e}, seq); err != nil {
		d.applying.Add(-1)
		d.commitMu.Lock()
		if d.conflicts[string(key)] == seq {
			delete(d.conflicts, string(key))
		}
		d.commitMu.Unlock()
		return err
	}
	d.applying.Add(-1)
	return nil
}

// Delete writes a tombstone.
func (d *DB) Delete(key []byte) error {
	if d.closed.Load() {
		return ErrClosed
	}
	t := d.NewTxn()
	t.buffer(key, nil)
	return t.Commit()
}

// Get returns the live value for key at the current visible sequence.
func (d *DB) Get(key []byte) ([]byte, error) {
	if d.closed.Load() {
		return nil, ErrClosed
	}
	e, found, err := d.getEntry(key, d.visibleSeq.Load())
	if err != nil {
		return nil, err
	}
	if !found || e.IsTomb() {
		return nil, ErrNotFound
	}
	return e.Value, nil
}

// Has reports whether key holds a live value at the current visible
// sequence. It walks the same sources as Get but stops at the winning
// entry's header: no value copy, no value-log deref — a vlog pointer
// already proves existence. Existence checks (EXISTS, SETNX, DEL)
// skip the value's memory and I/O entirely.
func (d *DB) Has(key []byte) (bool, error) {
	if d.closed.Load() {
		return false, ErrClosed
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	at := d.visibleSeq.Load()
	if e, ok := d.mem.Get(key, at); ok {
		return !e.IsTomb(), nil
	}
	for _, m := range d.imms {
		if e, ok := m.Get(key, at); ok {
			return !e.IsTomb(), nil
		}
	}
	// L0: newest-first, same span and bloom checks as getEntry.
	for _, f := range d.levels[0] {
		r, re, err := d.reader(f)
		if err != nil {
			return false, err
		}
		first := r.FirstKey()
		if first != nil && (core.Entry{Key: key}).CompareKey(first) < 0 {
			re.release()
			continue
		}
		last := r.LastKey()
		if last != nil && (core.Entry{Key: key}).CompareKey(last) > 0 {
			re.release()
			continue
		}
		if !r.MayContain(key) {
			re.release()
			continue
		}
		if e, ok, err := r.Get(key, at); err != nil {
			re.release()
			return false, err
		} else if ok {
			re.release()
			return !e.IsTomb(), nil
		}
		re.release()
	}
	// Deeper levels: files do not overlap; mirror getEntry's sorted
	// view and its linear fallback.
	for lv := 1; lv < len(d.levels); lv++ {
		files, sortedOK := d.sortedView(lv)
		if !sortedOK {
			gen0 := atomic.LoadInt64(&d.sortedGen[lv])
			names := append([]string(nil), d.levels[lv]...)
			files, sortedOK = d.sortedLevel(lv, names, gen0)
		}
		if sortedOK {
			idx := sort.Search(len(files), func(i int) bool {
				return (core.Entry{Key: files[i].first}).CompareKey(key) > 0
			})
			for j := idx - 1; j >= 0; j-- {
				if (core.Entry{Key: files[j].last}).CompareKey(key) < 0 {
					break // the span ends before the key
				}
				r, re, err := d.reader(files[j].name)
				if err != nil {
					return false, err
				}
				if !r.MayContain(key) {
					re.release()
					if (core.Entry{Key: files[j].last}).CompareKey(key) > 0 {
						break // key strictly inside this span: no other file can hold it
					}
					continue
				}
				if e, gok, err := r.Get(key, at); err != nil {
					re.release()
					return false, err
				} else if gok {
					re.release()
					return !e.IsTomb(), nil
				}
				re.release()
				if (core.Entry{Key: files[j].last}).CompareKey(key) > 0 {
					break
				}
				// last == key: a size split can share one boundary key
				// across two files; keep walking.
			}
			continue
		}
		for _, f := range d.levels[lv] {
			r, re, err := d.reader(f)
			if err != nil {
				return false, err
			}
			first := r.FirstKey()
			if first != nil && (core.Entry{Key: key}).CompareKey(first) < 0 {
				re.release()
				continue
			}
			last := r.LastKey()
			if last != nil && (core.Entry{Key: key}).CompareKey(last) > 0 {
				re.release()
				continue
			}
			if !r.MayContain(key) {
				re.release()
				continue
			}
			if e, ok, err := r.Get(key, at); err != nil {
				re.release()
				return false, err
			} else if ok {
				re.release()
				return !e.IsTomb(), nil
			}
			re.release()
		}
	}
	return false, nil
}

// derefVLog materializes a value-log pointer into owned bytes. It runs
// on every read-path return of a found entry, under d.mu: compaction
// must not delete a drained log file mid-read.
func (d *DB) derefVLog(e core.Entry) (core.Entry, error) {
	if e.Kind != core.KindVPut {
		return e, nil
	}
	if len(e.Value) != 16 || d.vlog == nil {
		return e, fmt.Errorf("faze: value-log record for %q: %w", e.Key, core.ErrCorrupt)
	}
	v, err := d.vlog.Read(core.ParseVPtr(e.Value))
	if err != nil {
		return e, err
	}
	e.Value = v
	e.Kind = core.KindPut // the pointer is gone; this is an ordinary put now
	return e, nil
}

// dropVLogRef records that a compaction dropped a value-log reference
// and deletes the file when nothing references it anymore. The active
// append file is never deleted; deletion of a file with an in-flight
// read is retried by the sweeper (the log tracks the borrows).
func (d *DB) dropVLogRef(p core.VLogPtr) {
	d.mu.Lock()
	if d.vlogLive == nil {
		d.mu.Unlock()
		return
	}
	live, ok := d.vlogLive[p.FID]
	if !ok {
		d.mu.Unlock()
		return
	}
	live -= int64(p.Len)
	if live > 0 {
		d.vlogLive[p.FID] = live
		d.mu.Unlock()
		return
	}
	active := uint32(0)
	if d.vlog != nil {
		active = d.vlog.Active()
	}
	if p.FID == active {
		d.vlogLive[p.FID] = 0
		d.mu.Unlock()
		return
	}
	delete(d.vlogLive, p.FID)
	d.mu.Unlock()
	if d.vlog == nil {
		return
	}
	if err := d.vlog.Delete(p.FID); err != nil {
		// Keep a zero count: the sweeper retries drained files (an
		// in-flight read borrows the file; vlog.ErrBusy marks it).
		fmt.Fprintf(os.Stderr, "faze: vlog delete %d: %v\n", p.FID, err)
		d.mu.Lock()
		d.vlogLive[p.FID] = 0
		d.mu.Unlock()
	}
}

// dropVLogRefEntry drops the value-log reference an entry holds, if it
// holds one. Tombstones and inline values are no-ops.
func (d *DB) dropVLogRefEntry(e core.Entry) {
	if e.Kind == core.KindVPut && len(e.Value) == 16 {
		d.dropVLogRef(core.ParseVPtr(e.Value))
	}
}

// retryVlogDeletes retries drained files whose deletion an in-flight
// read once deferred. Called on the sweeper's tick.
func (d *DB) retryVlogDeletes() {
	d.mu.RLock()
	fids := make([]uint32, 0, len(d.vlogLive))
	for fid, live := range d.vlogLive {
		if live == 0 {
			fids = append(fids, fid)
		}
	}
	d.mu.RUnlock()
	for _, fid := range fids {
		d.dropVLogRef(core.VLogPtr{FID: fid})
	}
}

// getEntry resolves key at snapshot seq across memtable, immutable
// memtables and levels (newest source wins). Read errors from storage
// (a corrupt table, an unopenable file) are returned, never silently
// skipped: a miss on unreadable data would lie to the caller.
// runReleases frees reader borrows taken by a short-lived read path
// (Scan): every entry's release runs even when the walk returns early.
func runReleases(releases []*readerEntry) {
	for _, e := range releases {
		e.release()
	}
}

func (d *DB) getEntry(key []byte, at uint64) (core.Entry, bool, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	// A version in a newer source decides, tombstone included: a delete
	// here shadows every older copy on lower levels.
	if e, ok := d.mem.Get(key, at); ok {
		if e.IsTomb() {
			return core.Entry{}, false, nil
		}
		de, err := d.derefVLog(e)
		return de, true, err
	}
	for _, m := range d.imms {
		if e, ok := m.Get(key, at); ok {
			if e.IsTomb() {
				return core.Entry{}, false, nil
			}
			de, err := d.derefVLog(e)
			return de, true, err
		}
	}
	// L0: d.levels[0] is kept newest-first (flushes prepend; compaction
	// preserves order), so it can be walked directly.
	for _, f := range d.levels[0] {
		r, re, err := d.reader(f)
		if err != nil {
			return core.Entry{}, false, err
		}
		// L0 files overlap each other, but a key outside a file's own
		// [FirstKey, LastKey] span cannot be in it, and the bloom
		// filter says the same for keys inside the span. Both checks
		// are in-memory; without them the walk decodes a block per
		// file on every miss.
		first := r.FirstKey()
		if first != nil && (core.Entry{Key: key}).CompareKey(first) < 0 {
			re.release()
			continue
		}
		last := r.LastKey()
		if last != nil && (core.Entry{Key: key}).CompareKey(last) > 0 {
			re.release()
			continue
		}
		if !r.MayContain(key) {
			re.release()
			continue
		}
		if e, ok, err := r.Get(key, at); err != nil {
			re.release()
			return core.Entry{}, false, err
		} else if ok {
			// decodeGet returned a borrow of the block's bytes; the
			// caller of getEntry only wants the value, so copy that
			// once here and let the key go.
			re.release()
			de, derr := d.derefVLog(valueCopy(e))
			return de, true, derr
		}
		re.release()
	}
	// Deeper levels: files do not overlap. The level's files are kept
	// sorted by first key with cached spans, so one binary search finds
	// the file that can hold the key; without the sorted view, walk the
	// level linearly with per-file checks.
	for lv := 1; lv < len(d.levels); lv++ {
		files, sortedOK := d.sortedView(lv)
		if !sortedOK {
			gen0 := atomic.LoadInt64(&d.sortedGen[lv])
			names := append([]string(nil), d.levels[lv]...)
			files, sortedOK = d.sortedLevel(lv, names, gen0)
		}
		if sortedOK {
			idx := sort.Search(len(files), func(i int) bool {
				return (core.Entry{Key: files[i].first}).CompareKey(key) > 0
			})
			for j := idx - 1; j >= 0; j-- {
				if (core.Entry{Key: files[j].last}).CompareKey(key) < 0 {
					break // the span ends before the key
				}
				r, re, err := d.reader(files[j].name)
				if err != nil {
					return core.Entry{}, false, err
				}
				if !r.MayContain(key) {
					re.release()
					if (core.Entry{Key: files[j].last}).CompareKey(key) > 0 {
						break // key strictly inside this span: no other file can hold it
					}
					continue
				}
				if e, gok, err := r.Get(key, at); err != nil {
					re.release()
					return core.Entry{}, false, err
				} else if gok {
					re.release()
					de, derr := d.derefVLog(derefCopy(e))
					return de, true, derr // owned bytes; see above
				}
				re.release()
				if (core.Entry{Key: files[j].last}).CompareKey(key) > 0 {
					break
				}
				// last == key: a size split can share one boundary key
				// across two files; keep walking.
			}
			continue
		}
		for _, f := range d.levels[lv] {
			r, re, err := d.reader(f)
			if err != nil {
				return core.Entry{}, false, err
			}
			first := r.FirstKey()
			if first != nil && (core.Entry{Key: key}).CompareKey(first) < 0 {
				re.release()
				continue
			}
			last := r.LastKey()
			if last != nil && (core.Entry{Key: key}).CompareKey(last) > 0 {
				re.release()
				continue
			}
			if !r.MayContain(key) {
				re.release()
				continue
			}
			if e, ok, err := r.Get(key, at); err != nil {
				re.release()
				return core.Entry{}, false, err
			} else if ok {
				re.release()
				de, derr := d.derefVLog(derefCopy(e))
				return de, true, derr // owned bytes; see above
			}
			re.release()
		}
	}
	return core.Entry{}, false, nil
}

// levelFile pairs a level's file name with its key span, cached so the
// read path can binary-search a level instead of walking it file by
// file.
type levelFile struct {
	name        string
	first, last []byte
}

// bumpLevelGen records a mutation of a level's file list. A sorted view
// rebuilt from an older generation is never published: sortedLevel
// checks the generation again before storing.
func (d *DB) bumpLevelGen(lv int) {
	if lv >= 1 && lv < len(d.sortedGen) {
		atomic.AddInt64(&d.sortedGen[lv], 1)
	}
}

// fileBounds reads a file's smallest and largest key through a
// throwaway reader: the first key decodes from block 0, the last comes
// off the index. Nothing stays cached or mapped.
func (d *DB) fileBounds(name string) (first, last []byte, err error) {
	r, err := sst.Open(filepath.Join(d.opts.Dir, name), d.enc, -1)
	if err != nil {
		return nil, nil, err
	}
	defer r.Close()
	first = append([]byte(nil), r.FirstKey()...)
	last = append([]byte(nil), r.LastKey()...)
	if first == nil || last == nil {
		return nil, nil, fmt.Errorf("sst %s: unreadable bounds", name)
	}
	return first, last, nil
}

// levelView is a published sorted view of one level: its files with
// cached key spans, sorted by first key, tagged with the level
// generation it was built from.
type levelView struct {
	gen   int64
	files []levelFile
}

// sortedView returns the published sorted view for level lv when its
// generation still matches the level's current one. It touches no
// locks and allocates nothing, so it is the hot path.
func (d *DB) sortedView(lv int) ([]levelFile, bool) {
	if lv < 0 || lv >= len(d.sortedViews) {
		return nil, false
	}
	if v := d.sortedViews[lv].Load(); v != nil && v.gen == atomic.LoadInt64(&d.sortedGen[lv]) {
		return v.files, true
	}
	return nil, false
}

// sortedLevel returns level lv's files sorted by first key with cached
// spans. names and gen0 are the caller's snapshot of d.levels[lv] and
// its generation, taken under d.mu.RLock. The fast path serves a
// published view whose generation still matches; otherwise the view is
// rebuilt (file I/O) and published only when the level has not moved
// since the snapshot. ok is false when the level moved mid-build or a
// file could not be read; callers fall back to the linear walk. No
// locks are taken here, so it is safe to call while holding d.mu.RLock.
func (d *DB) sortedLevel(lv int, names []string, gen0 int64) (files []levelFile, ok bool) {
	if lv < 0 || lv >= len(d.sortedViews) {
		return nil, false
	}
	if v := d.sortedViews[lv].Load(); v != nil && v.gen == atomic.LoadInt64(&d.sortedGen[lv]) {
		return v.files, true
	}
	built := make([]levelFile, 0, len(names))
	for _, name := range names {
		first, last, err := d.fileBounds(name)
		if err != nil {
			return nil, false
		}
		built = append(built, levelFile{name: name, first: first, last: last})
	}
	sort.Slice(built, func(i, j int) bool {
		return (core.Entry{Key: built[i].first}).CompareKey(built[j].first) < 0
	})
	if atomic.LoadInt64(&d.sortedGen[lv]) != gen0 {
		return nil, false // the level moved mid-build
	}
	d.sortedViews[lv].Store(&levelView{gen: gen0, files: built})
	return built, true
}

// spanWindow returns the [lo, hi) slice of a first-key-sorted file list
// whose spans can intersect [start, end] (nil end = unbounded). Under
// the level non-overlap invariant the last keys are sorted too, so both
// bounds are binary searches.
func spanWindow(files []levelFile, start, end []byte) (int, int) {
	lo := sort.Search(len(files), func(i int) bool {
		return (core.Entry{Key: files[i].last}).CompareKey(start) >= 0
	})
	hi := len(files)
	if end != nil {
		hi = sort.Search(len(files), func(i int) bool {
			return (core.Entry{Key: files[i].first}).CompareKey(end) > 0
		})
	}
	return lo, hi
}

// readerEntry wraps a cached SST reader with a borrow count. A
// compaction retires files; a retired reader's mmap stays alive only
// while a borrow is out and is unmapped at the last release. Without
// the refcount the cache grows with every flush and retired files'
// mapped pages pile up in the process RSS.
// readerRetired packs the retired bit into the top bit of
// readerEntry.refs, so a release never needs readerMu: the last
// release of a retired reader observes the bit and unmaps it, and a
// retire that lands on an empty count closes it itself.
const readerRetired int64 = -1 << 63

type readerEntry struct {
	r         *sst.Reader
	db        *DB
	refs      atomic.Int64 // borrow count | readerRetired bit
	lastUse   atomic.Int64 // LRU tick of the last borrow
	closeOnce sync.Once
}

// closeIfRetired unmaps and closes the reader exactly once.
func (e *readerEntry) closeIfRetired() {
	e.closeOnce.Do(func() { e.r.Close() })
}

// reader opens (and caches) an SST reader for a file in the DB dir.
// Safe for concurrent use; it does not require d.mu. The returned
// entry MUST be released (entry.release()) when done with the reader.
func (d *DB) reader(name string) (*sst.Reader, *readerEntry, error) {
	tick := d.readerClock.Add(1)
	d.readerMu.RLock()
	if e := d.readers[name]; e != nil {
		e.refs.Add(1)
		e.lastUse.Store(tick)
		d.readerMu.RUnlock()
		return e.r, e, nil
	}
	d.readerMu.RUnlock()
	// Block keys include the file id so blocks from different files
	// never collide in the shared cache.
	fid := uint64(0)
	if base := strings.TrimSuffix(name, ".sst"); base != name {
		if n, err := strconv.ParseUint(base, 10, 64); err == nil {
			fid = n
		}
	}
	var r *sst.Reader
	var err error
	if d.blockCache != nil {
		r, err = sst.OpenShared(filepath.Join(d.opts.Dir, name), d.enc, fid, d.blockCache)
	} else {
		r, err = sst.Open(filepath.Join(d.opts.Dir, name), d.enc, d.opts.ReaderCacheBytes)
	}
	if err != nil {
		return nil, nil, err
	}
	d.readerMu.Lock()
	if old := d.readers[name]; old != nil {
		old.refs.Add(1)
		old.lastUse.Store(tick)
		d.readerMu.Unlock()
		r.Close() // lost the race; the cached reader wins
		return old.r, old, nil
	}
	e := &readerEntry{r: r, db: d}
	d.readers[name] = e
	d.readerCount.Add(1)
	e.refs.Add(1)
	e.lastUse.Store(tick)
	d.evictReadersLocked()
	d.readerMu.Unlock()
	return e.r, e, nil
}

// release ends one borrow. Lock-free in the common case: the retired
// bit lives in the top bit of refs, so the last release of a retired
// reader unmaps it without taking readerMu. readerMu is taken only
// when the cache sits above its cap: a Get borrows several readers at
// once, so the cache can sit above its cap while those borrows are
// out, and the releases are what shrink it back.
func (e *readerEntry) release() {
	n := e.refs.Add(-1)
	if n == readerRetired {
		e.closeIfRetired()
		return
	}
	if n == 0 && e.db.opts.MaxOpenReaders > 0 && e.db.readerCount.Load() > int64(e.db.opts.MaxOpenReaders) {
		e.db.readerMu.Lock()
		e.db.evictReadersLocked()
		e.db.readerMu.Unlock()
	}
}

// evictReadersLocked keeps the open-reader cache within MaxOpenReaders
// by closing the least recently used unborrowed readers. Only readers
// with no borrow out are touched, and every evicted file reopens on
// demand. Retired readers never appear here: compaction removes them
// from the map as it retires them. Callers hold readerMu for writing.
func (d *DB) evictReadersLocked() {
	max := d.opts.MaxOpenReaders
	if max <= 0 || len(d.readers) <= max {
		return
	}
	type victim struct {
		name string
		e    *readerEntry
	}
	victims := make([]victim, 0, len(d.readers)-max)
	for name, e := range d.readers {
		if e.refs.Load() == 0 {
			victims = append(victims, victim{name, e})
		}
	}
	sort.Slice(victims, func(i, j int) bool {
		return victims[i].e.lastUse.Load() < victims[j].e.lastUse.Load()
	})
	for _, v := range victims {
		if len(d.readers) <= max {
			break
		}
		delete(d.readers, v.name)
		d.readerCount.Add(-1)
		v.e.r.Close()
	}
}

// Scan returns all live key/value pairs with key in [start, end] at the
// current visible sequence. end == nil means unbounded.
func (d *DB) Scan(start, end []byte) ([]core.Entry, error) {
	return d.ScanContext(context.Background(), start, end)
}

// ScanContext is Scan with cancellation: the merge loop checks ctx as
// it walks and returns its error when done. Scans are the only
// long-lived read; Put/Get are bounded microsecond operations and take
// no context.
func (d *DB) ScanContext(ctx context.Context, start, end []byte) ([]core.Entry, error) {
	if d.closed.Load() {
		return nil, ErrClosed
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	at := d.visibleSeq.Load()
	return d.scanRange(ctx, start, end, at)
}

func (d *DB) scanRange(ctx context.Context, start, end []byte, at uint64) ([]core.Entry, error) {
	d.mu.RLock()
	var rank int
	var srcs []*src
	addMem := func(m *memtable.Memtable) {
		srcs = append(srcs, &src{it: m.IterAt(start, at), rank: rank})
		rank++
	}
	addMem(d.mem)
	for i := len(d.imms) - 1; i >= 0; i-- {
		addMem(d.imms[i])
	}
	var releases []*readerEntry
	defer func() { runReleases(releases) }()
	l0 := append([]string(nil), d.levels[0]...)
	sort.Slice(l0, func(i, j int) bool { return l0[i] > l0[j] })
	for _, f := range l0 {
		r, release, err := d.reader(f)
		if err != nil {
			d.mu.RUnlock()
			return nil, err
		}
		releases = append(releases, release)
		// Skip files whose span cannot intersect [start, end]: a file
		// entirely below start or entirely above end contributes
		// nothing to the scan.
		if last := r.LastKey(); last != nil && (core.Entry{Key: start}).CompareKey(last) > 0 {
			continue
		}
		if end != nil {
			if first := r.FirstKey(); first != nil && (core.Entry{Key: end}).CompareKey(first) < 0 {
				continue
			}
		}
		it, err := r.SeekGE(start, at)
		if err != nil {
			d.mu.RUnlock()
			return nil, err
		}
		srcs = append(srcs, &src{it: it, rank: rank})
		rank++
	}
	for lv := 1; lv < len(d.levels); lv++ {
		files, sortedOK := d.sortedView(lv)
		if !sortedOK {
			gen0 := atomic.LoadInt64(&d.sortedGen[lv])
			names := append([]string(nil), d.levels[lv]...)
			files, sortedOK = d.sortedLevel(lv, names, gen0)
		}
		if sortedOK {
			lo, hi := spanWindow(files, start, end)
			for _, lf := range files[lo:hi] {
				r, release, err := d.reader(lf.name)
				if err != nil {
					d.mu.RUnlock()
					return nil, err
				}
				releases = append(releases, release)
				it, err := r.SeekGE(start, at)
				if err != nil {
					d.mu.RUnlock()
					return nil, err
				}
				if os.Getenv("FAZE_TRACE") != "" {
					minS, maxS := r.SeqRange()
					fmt.Fprintf(os.Stderr, "TRACE scan src %s count=%d seq=[%d,%d] nblocks=%d\n", lf.name, r.Count(), minS, maxS, r.NumBlocks())
				}
				srcs = append(srcs, &src{it: it, rank: rank})
				rank++
			}
			continue
		}
		for _, f := range d.levels[lv] {
			r, release, err := d.reader(f)
			if err != nil {
				d.mu.RUnlock()
				return nil, err
			}
			releases = append(releases, release)
			// Same span skip as L0 above.
			if last := r.LastKey(); last != nil && (core.Entry{Key: start}).CompareKey(last) > 0 {
				continue
			}
			if end != nil {
				if first := r.FirstKey(); first != nil && (core.Entry{Key: end}).CompareKey(first) < 0 {
					continue
				}
			}
			it, err := r.SeekGE(start, at)
			if err != nil {
				d.mu.RUnlock()
				return nil, err
			}
			if os.Getenv("FAZE_TRACE") != "" {
				minS, maxS := r.SeqRange()
				fmt.Fprintf(os.Stderr, "TRACE scan src %s count=%d seq=[%d,%d] nblocks=%d\n", f, r.Count(), minS, maxS, r.NumBlocks())
			}
			srcs = append(srcs, &src{it: it, rank: rank})
			rank++
		}
	}
	d.mu.RUnlock()

	m := newMergeIter(srcs)
	defer m.Close()
	var out []core.Entry
	var lastKey []byte
	haveLast := false
	for i := 0; ; i++ {
		if i%256 == 0 {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
		}
		e, ok := m.Next()
		if !ok {
			break
		}
		if m.err != nil {
			return nil, m.err
		}
		if e.Seq > at {
			continue // too new for this snapshot; key not yet resolved
		}
		if haveLast && e.CompareKey(lastKey) == 0 {
			continue // older version of an already-resolved key
		}
		if end != nil && e.CompareKey(end) > 0 {
			break
		}
		lastKey = append(lastKey[:0], e.Key...)
		haveLast = true
		if e.IsTomb() {
			continue
		}
		if e.Kind == core.KindVPut {
			de, err := d.derefVLog(e)
			if err != nil {
				return nil, err
			}
			e = de // the value is bytes just read from the log
		}
		// Pack what we keep: key and value share one backing slice
		// (3-index capped key), halving the heap objects per row.
		kv := make([]byte, len(e.Key)+len(e.Value))
		copy(kv, e.Key)
		copy(kv[len(e.Key):], e.Value)
		k := len(e.Key)
		out = append(out, core.Entry{
			Key:   kv[:k:k],
			Value: kv[k:],
			Seq:   e.Seq, Kind: e.Kind,
		})
	}
	return out, nil
}

// Keys returns every live key in [start, end) at the current visible
// sequence. Values are never materialized: the walk skips the
// value-log dereference and the value copies, so tools that walk the
// keyspace (SCAN, KEYS, DBSIZE) cost key-sized reads instead of one
// full value read per key.
func (d *DB) Keys(start, end []byte) ([][]byte, error) {
	if d.closed.Load() {
		return nil, ErrClosed
	}
	it := d.newIteratorAt(start, end, d.visibleSeq.Load())
	it.keysOnly = true
	it.pinned = true
	d.snapMu.Lock()
	d.snaps = append(d.snaps, it.at)
	d.snapMu.Unlock()
	defer it.Close()
	out := make([][]byte, 0, 64)
	for it.Next() {
		out = append(out, append([]byte(nil), it.Entry().Key...))
	}
	return out, it.Err()
}

// Stats returns human-readable engine statistics.
type Stats struct {
	Levels        []LevelStat
	WALBytes      int64
	MemtableBytes int64
	VisibleSeq    uint64
	// Operator fields for "is retention keeping up":
	L0Files           int    // files at L0 (flush backlog)
	CompactPending    int    // levels currently over their trigger
	OldestSnapshotSeq uint64 // read point holding back version GC
	Tombstones        int64  // live tombstones (written minus reclaimed)
	TombstoneBytes    int64  // their approximate bytes
	VlogFiles         int    // value log files on disk
	VlogBytes         int64  // value log bytes on disk
}

// LevelStat describes one level.
type LevelStat struct {
	Level int
	Files int
	Bytes int64
}

// Stats snapshots current engine statistics.
func (d *DB) Stats() Stats {
	d.mu.RLock()
	defer d.mu.RUnlock()
	s := Stats{WALBytes: d.wal.Size(), MemtableBytes: d.mem.SizeBytes(),
		VisibleSeq: d.visibleSeq.Load(), L0Files: len(d.levels[0]),
		OldestSnapshotSeq: d.minActiveSeq(),
		Tombstones:        d.tombCount.Load(), TombstoneBytes: d.tombBytes.Load()}
	if d.vlog != nil {
		files := d.vlog.Files()
		s.VlogFiles = len(files)
		for _, sz := range files {
			s.VlogBytes += sz
		}
	}
	if d.levels[0] != nil && len(d.levels[0]) >= d.opts.L0Trigger {
		s.CompactPending++
	}
	for lv := 1; lv < len(d.levels); lv++ {
		if len(d.levels[lv]) >= d.opts.LevelRatio {
			s.CompactPending++
		}
	}
	for lv, files := range d.levels {
		ls := LevelStat{Level: lv, Files: len(files)}
		for _, f := range files {
			if st, err := os.Stat(filepath.Join(d.opts.Dir, f)); err == nil {
				ls.Bytes += st.Size()
			}
		}
		s.Levels = append(s.Levels, ls)
	}
	return s
}

func (s Stats) String() string {
	var b strings.Builder
	fmt.Fprintf(&b, "visible_seq=%d memtable=%dB wal=%dB l0_files=%d compact_pending=%d oldest_snapshot_seq=%d tombstones=%d tombstone_bytes=%d\n",
		s.VisibleSeq, s.MemtableBytes, s.WALBytes, s.L0Files, s.CompactPending,
		s.OldestSnapshotSeq, s.Tombstones, s.TombstoneBytes)
	for _, l := range s.Levels {
		fmt.Fprintf(&b, "  L%d: %d files, %d bytes\n", l.Level, l.Files, l.Bytes)
	}
	return b.String()
}

// fcntlLock takes or releases a whole-file POSIX record lock (non-blocking).
func fcntlLock(f *os.File, typ int16) error {
	ft := syscall.Flock_t{Type: typ, Whence: 0, Start: 0, Len: 0}
	return syscall.FcntlFlock(f.Fd(), syscall.F_SETLK, &ft)
}
