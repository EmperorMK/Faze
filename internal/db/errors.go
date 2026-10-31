package db

import "errors"

import "gitlab.com/emperormk01/flint/internal/core"

// Sentinel errors production callers branch on with errors.Is.

// ErrNotFound is returned by Get when a key has no live value.
var ErrNotFound = errors.New("flint: key not found")

// ErrConflict is returned by Txn.Commit under a write-write or read-write
// conflict (optimistic concurrency, first committer wins).
var ErrConflict = errors.New("flint: transaction conflict")

// ErrClosed is returned by every operation after Close.
var ErrClosed = errors.New("flint: database closed")

// ErrLocked is returned by Open when another process holds the data
// directory's lock file.
var ErrLocked = errors.New("flint: data directory locked by another process")

// ErrCorrupt is returned when data on disk fails its integrity checks.
// The corruption recovery policy (see README): the WAL replays as a
// clean prefix and its unreadable tail is truncated away, so ErrCorrupt
// out of Open means the manifest or an SST is bad; Get and Scan surface
// it when a table block fails its CRC at read time.
var ErrCorrupt = core.ErrCorrupt

// ErrFormat is returned by Open when the data on disk was written by a
// newer flint format version than this build understands.
var ErrFormat = core.ErrFormat
