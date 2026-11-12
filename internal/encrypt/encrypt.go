// Package encrypt provides at-rest encryption for Faze's on-disk files.
//
// Design:
//
//   - AES-256-GCM is the only cipher. The master key never touches disk:
//     it arrives in memory from a key file, the environment or the
//     embedding process, and leaves the process only inside ciphertext.
//   - Envelope keys: every file gets its own random 32-byte data key
//     (DEK), stored in the file's header wrapped by the master key.
//     Compaction writes every rewritten file with a fresh DEK, so
//     re-encrypting under a rotated master key happens naturally as the
//     tree rewrites itself; no re-encrypt command is needed.
//   - Position binding: each ciphertext's AAD carries the file kind and
//     the record or block's byte offset, so ciphertext cannot be cut,
//     pasted or reordered within or across files without failing
//     authentication.
//   - keyID, a four-byte fingerprint of the master key, is stored in
//     every header so a reader can distinguish "wrong key" from "corrupt
//     file" without ever deriving the key from disk.
//
// Encrypted-file header (all file kinds):
//
//	magic       8 bytes   "FZENCRT\x01"
//	keyID       uint32
//	wrappedLen  uint32    (always wrappedDEKLen: nonce + sealed DEK)
//	wrapped     bytes     DEK sealed with the master key, AAD = scope
//
// Every file kind (WAL, SST, manifest) prefixes this header when
// encryption is enabled; plaintext files simply start with their own
// format, which never begins with this magic. Readers detect the header
// first and refuse to open an encrypted file without a key.
package encrypt

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
)

const (
	magic          = "FZENCRT\x01"
	keyLen         = 32 // AES-256
	wrappedDEKLen  = 12 + keyLen + 16
	minMaterialLen = 8
)

// File scopes bound a DEK to the kind of file it encrypts. A DEK from a
// WAL header cannot unwrap into an SST context or vice versa.
const (
	ScopeVLog     = "faze/vlog/v1"
	ScopeWAL      = "faze/wal/v1"
	ScopeSST      = "faze/sst/v1"
	ScopeManifest = "faze/manifest/v1"
)

// ErrEncrypted is returned when encrypted data is opened without a key.
// Callers wrap it with the file or directory name.
var ErrEncrypted = errors.New("faze: data is encrypted; provide the encryption key")

// ErrWrongKey is returned when a file's key fingerprint does not match
// the provided master key.
var ErrWrongKey = errors.New("faze: wrong master key")

// Config holds the derived master key. Construct it with NewConfig and
// keep it out of logs, heap dumps and anything serialized.
type Config struct {
	key []byte
	id  uint32
}

// NewConfig derives the 32-byte AES key from key material of any length
// (a passphrase, a hex string, raw bytes) with SHA-256, and computes the
// key fingerprint. The material itself is not retained.
func NewConfig(material []byte) (*Config, error) {
	if len(material) < minMaterialLen {
		return nil, fmt.Errorf("encrypt: key material too short (%d bytes, need >= %d)", len(material), minMaterialLen)
	}
	sum := sha256.Sum256(material)
	idSum := sha256.Sum256(append([]byte("faze/keyid\x00"), sum[:]...))
	id := binary.BigEndian.Uint32(idSum[:4])
	return &Config{key: sum[:], id: id}, nil
}

// KeyID returns the key's four-byte fingerprint, as stored in headers.
func (c *Config) KeyID() uint32 { return c.id }

// FileCipher encrypts the contents of one file under its own random
// data key.
type FileCipher struct {
	cfg  *Config
	dek  []byte
	aead cipher.AEAD
}

// NewFile creates a file cipher with a fresh random DEK and returns the
// header bytes to write at the file's start. scope must be one of the
// Scope constants for the file kind.
func (c *Config) NewFile(scope string) (*FileCipher, []byte, error) {
	dek := make([]byte, keyLen)
	if _, err := rand.Read(dek); err != nil {
		return nil, nil, fmt.Errorf("encrypt: %w", err)
	}
	fc, err := c.newFileCipher(dek)
	if err != nil {
		return nil, nil, err
	}
	hdr, err := c.wrapHeader(fc, scope)
	if err != nil {
		return nil, nil, err
	}
	return fc, hdr, nil
}

// OpenFile parses a file header and unwraps its DEK. header must begin
// with the encrypted-file magic (test with IsEncrypted first). The scope
// must match the one the header was written with, or unwrap fails.
func (c *Config) OpenFile(header []byte, scope string) (*FileCipher, error) {
	if c == nil {
		return nil, ErrEncrypted
	}
	if len(header) < len(magic)+8+wrappedDEKLen {
		return nil, fmt.Errorf("encrypt: short header: %w", ErrEncrypted)
	}
	if string(header[:len(magic)]) != magic {
		return nil, errors.New("encrypt: not an encrypted-file header")
	}
	if id := binary.BigEndian.Uint32(header[len(magic):]); id != c.id {
		return nil, fmt.Errorf("encrypt: file sealed under key %08x, this key is %08x: %w", id, c.id, ErrWrongKey)
	}
	wlen := binary.BigEndian.Uint32(header[len(magic)+4:])
	if int(wlen) != wrappedDEKLen {
		return nil, fmt.Errorf("encrypt: bad wrapped-key length %d: %w", wlen, ErrEncrypted)
	}
	wrapped := header[len(magic)+8:]
	block, err := aes.NewCipher(c.key)
	if err != nil {
		return nil, err
	}
	m, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	dek, err := m.Open(nil, wrapped[:12], wrapped[12:], []byte(scope))
	if err != nil {
		return nil, fmt.Errorf("encrypt: unwrapping file key: %w", ErrWrongKey)
	}
	return c.newFileCipher(dek)
}

// newFileCipher builds the file's AEAD from its DEK.
func (c *Config) newFileCipher(dek []byte) (*FileCipher, error) {
	block, err := aes.NewCipher(dek)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &FileCipher{cfg: c, dek: dek, aead: aead}, nil
}

// wrapHeader builds the header: magic, keyID, wrappedLen, wrapped DEK.
func (c *Config) wrapHeader(fc *FileCipher, scope string) ([]byte, error) {
	block, err := aes.NewCipher(c.key)
	if err != nil {
		return nil, err
	}
	m, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, m.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, fmt.Errorf("encrypt: %w", err)
	}
	sealed := m.Seal(nil, nonce, fc.dek, []byte(scope))
	hdr := make([]byte, 0, len(magic)+8+len(sealed))
	hdr = append(hdr, magic...)
	hdr = binary.BigEndian.AppendUint32(hdr, c.id)
	hdr = binary.BigEndian.AppendUint32(hdr, uint32(len(nonce)+len(sealed)))
	hdr = append(hdr, nonce...)
	hdr = append(hdr, sealed...)
	return hdr, nil
}

// Seal encrypts one record or block: a fresh random nonce followed by the
// ciphertext, with aad bound into the authentication tag.
func (fc *FileCipher) Seal(plain, aad []byte) []byte {
	nonce := make([]byte, fc.aead.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		// crypto/rand failing is unrecoverable; panic rather than write
		// a reusable nonce (which would break GCM's security model).
		panic("encrypt: " + err.Error())
	}
	out := make([]byte, 0, len(nonce)+len(plain)+16)
	out = append(out, nonce...)
	return fc.aead.Seal(out, nonce, plain, aad)
}

// Open decrypts a Seal blob, verifying aad against the tag.
func (fc *FileCipher) Open(blob, aad []byte) ([]byte, error) {
	if len(blob) < fc.aead.NonceSize()+16 {
		return nil, errors.New("encrypt: ciphertext too short")
	}
	plain, err := fc.aead.Open(nil, blob[:fc.aead.NonceSize()], blob[fc.aead.NonceSize():], aad)
	if err != nil {
		return nil, fmt.Errorf("encrypt: %w", ErrEncrypted)
	}
	return plain, nil
}

// IsEncrypted reports whether b begins with the encrypted-file magic.
func IsEncrypted(b []byte) bool {
	return len(b) >= len(magic) && string(b[:len(magic)]) == magic
}

// AADs: the caller binds each ciphertext to its position. Helpers build
// the aad for the WAL (record offset) and SST (block kind + offset).

// RecordAAD builds the AAD for the WAL record at file offset off.
func RecordAAD(off uint64) []byte {
	return binary.BigEndian.AppendUint64(nil, off)
}

// Block kinds as bound into SST block AADs.
const (
	BlockData  = byte(1)
	BlockIndex = byte(2)
	BlockBloom = byte(3)
)

// BlockAAD builds the AAD for an SST block of the given kind at offset.
func BlockAAD(kind byte, off uint64) []byte {
	out := []byte{kind}
	return binary.BigEndian.AppendUint64(out, off)
}

// Zero zeroes the config's key material. Best effort: Go cannot pin
// heap bytes, but this drops the plaintext copy from any slice the
// process still references.
func (c *Config) Zero() {
	for i := range c.key {
		c.key[i] = 0
	}
}

// HeaderLen returns the full length of the encrypted-file header that
// begins with prefix (which must hold at least the first 16 bytes).
func HeaderLen(prefix []byte) (int, error) {
	if len(prefix) < 16 {
		return 0, errors.New("encrypt: short header prefix")
	}
	if string(prefix[:len(magic)]) != magic {
		return 0, errors.New("encrypt: not an encrypted-file header")
	}
	wlen := binary.BigEndian.Uint32(prefix[len(magic)+4:])
	if wlen == 0 || wlen > 4096 {
		return 0, errors.New("encrypt: implausible wrapped-key length")
	}
	return len(magic) + 8 + int(wlen), nil
}
