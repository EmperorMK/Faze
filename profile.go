package faze

import (
	"fmt"
	"strings"
	"time"
)

// Profile names a tuning preset applied to Options at setup, so a user
// can pick the shape that fits their workload instead of hand-tuning
// nine knobs. Apply one with Options.ApplyProfile, then override any
// single field you need afterward. Profiles never touch durability
// (NoSync, WALBufferKB): that choice stays the caller's.

type Profile string

const (
	// ProfileBalanced is the shipped default: moderate memtables, 4 KiB
	// blocks, compaction every 4 L0 files. A reasonable starting point
	// for mixed read/write workloads with no dominant axis.
	ProfileBalanced Profile = "balanced"
	// ProfileHotReads tunes for point-read latency under durable writes:
	// smaller blocks (less decompressed per lookup), a larger memtable
	// (fewer flushes, so fewer L0 files the read path must consult), a
	// shallower L0 trigger and larger SSTs (fewer files per level).
	ProfileHotReads Profile = "hot-reads"
	// ProfileBulkIngest tunes for sustained write throughput and scan
	// efficiency: a large memtable and big SSTs (fewer flushes, fewer
	// files, less manifest churn), larger blocks (better sequential I/O;
	// point reads are gated by bloom filters either way), a higher L0
	// trigger and level ratio (compaction runs less often while
	// ingesting), and a small group-commit delay that amortizes one
	// fdatasync across concurrent durable writers.
	ProfileBulkIngest Profile = "bulk-ingest"
	// ProfileLowMemory tunes for a small footprint: a 1 MiB memtable,
	// small blocks and small SSTs, with compaction triggered early so
	// file sets stay small. Expect more compaction and flush churn.
	ProfileLowMemory Profile = "low-memory"
)

// ValidProfiles returns the profile names ApplyProfile accepts.
func ValidProfiles() []string {
	return []string{string(ProfileBalanced), string(ProfileHotReads),
		string(ProfileBulkIngest), string(ProfileLowMemory)}
}

// ApplyProfile sets the knobs a tuning preset owns, overwriting values
// already present; call it before overriding individual fields. It never
// changes NoSync or WALBufferKB (durability), and files already on disk
// keep the parameters they were written with. Unknown names return an
// error naming the valid profiles.
func (o *Options) ApplyProfile(p Profile) error {
	const mib = 1 << 20
	switch p {
	case ProfileBalanced:
		o.MemTableSize = 4 * mib
		o.BlockSize = 4096
		o.L0Trigger = 4
		o.LevelRatio = 4
		o.MaxLevel = 5
		o.SSTMaxSize = 16 * mib
		o.GroupCommitDelay = 0
	case ProfileHotReads:
		o.MemTableSize = 16 * mib
		o.BlockSize = 2048
		o.L0Trigger = 3
		o.LevelRatio = 4
		o.MaxLevel = 5
		o.SSTMaxSize = 32 * mib
		o.GroupCommitDelay = 0
	case ProfileBulkIngest:
		o.MemTableSize = 32 * mib
		o.BlockSize = 8192
		o.L0Trigger = 8
		o.LevelRatio = 6
		o.MaxLevel = 5
		o.SSTMaxSize = 64 * mib
		o.GroupCommitDelay = 2 * time.Millisecond
	case ProfileLowMemory:
		o.MemTableSize = 1 * mib
		o.BlockSize = 2048
		o.L0Trigger = 3
		o.LevelRatio = 4
		o.MaxLevel = 5
		o.SSTMaxSize = 4 * mib
		o.GroupCommitDelay = 0
		o.BlockCacheBytes = 4 * mib
		o.ValueLogThreshold = 512 * 1024
		o.ReturnMemoryBytes = 32 * mib
		o.MaxOpenReaders = 128
	default:
		return fmt.Errorf("unknown profile %q (valid: %s)", p, strings.Join(ValidProfiles(), ", "))
	}
	return nil
}
