package faze

import "errors"

import (
	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

// Sentinel errors production callers branch on with errors.Is.

// ErrNotFound is returned by Get when a key has no live value.
var ErrNotFound = errors.New("faze: key not found")

// ErrConflict is returned by Txn.Commit under a write-write or read-write
// conflict (optimistic concurrency, first committer wins).
var ErrConflict = errors.New("faze: transaction conflict")

// ErrClosed is returned by every operation after Close.
var ErrClosed = errors.New("faze: database closed")

// ErrLocked is returned by Open when another process holds the data
// directory's lock file.
var ErrLocked = errors.New("faze: data directory locked by another process")

// ErrCorrupt is returned when data on disk fails its integrity checks.
// The corruption recovery policy (see README): the WAL replays as a
// clean prefix and its unreadable tail is truncated away, so ErrCorrupt
// out of Open means the manifest or an SST is bad; Get and Scan surface
// it when a table block fails its CRC at read time.
var ErrCorrupt = core.ErrCorrupt

// ErrFormat is returned by Open when the data on disk was written by a
// newer faze format version than this build understands.
var ErrFormat = core.ErrFormat

// ErrEncrypted is returned when encrypted data is opened without an
// encryption key: the database (or one file in it) was written with
// Options.Encryption set, and this process supplied none.
var ErrEncrypted = encrypt.ErrEncrypted

// ErrWrongKey is returned when data on disk was sealed under a
// different master key than the one supplied.
var ErrWrongKey = encrypt.ErrWrongKey

// EncryptionConfig is the public form of the at-rest encryption
// configuration. Assign it to Options.Encryption to open an encrypted
// database; NewEncryptionConfig builds one from raw key material.
type EncryptionConfig = encrypt.Config

// NewEncryptionConfig builds an encryption configuration from raw key
// material (any length; stretched internally).
func NewEncryptionConfig(material []byte) (*EncryptionConfig, error) {
	return encrypt.NewConfig(material)
}
