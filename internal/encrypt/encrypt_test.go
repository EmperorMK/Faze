package encrypt

import (
	"bytes"
	"errors"
	"testing"
)

func newCfg(t *testing.T) *Config {
	t.Helper()
	c, err := NewConfig([]byte("test-master-key-material-passphrase"))
	if err != nil {
		t.Fatal(err)
	}
	return c
}

func TestRoundtrip(t *testing.T) {
	cfg := newCfg(t)
	fc, hdr, err := cfg.NewFile(ScopeWAL)
	if err != nil {
		t.Fatal(err)
	}
	if !IsEncrypted(hdr) {
		t.Fatal("header lacks magic")
	}
	plain := []byte("hello secret world, secret hello world")
	blob := fc.Seal(plain, RecordAAD(42))
	got, err := fc.Open(blob, RecordAAD(42))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, plain) {
		t.Fatal("roundtrip mismatch")
	}
}

func TestAadBinding(t *testing.T) {
	cfg := newCfg(t)
	fc, _, err := cfg.NewFile(ScopeWAL)
	if err != nil {
		t.Fatal(err)
	}
	blob := fc.Seal([]byte("data"), RecordAAD(0))
	if _, err := fc.Open(blob, RecordAAD(1)); err == nil {
		t.Fatal("reordered offset accepted")
	}
}

func TestTamperDetected(t *testing.T) {
	cfg := newCfg(t)
	fc, _, err := cfg.NewFile(ScopeSST)
	if err != nil {
		t.Fatal(err)
	}
	blob := fc.Seal([]byte("data"), BlockAAD(BlockData, 0))
	blob[len(blob)-1] ^= 1
	if _, err := fc.Open(blob, BlockAAD(BlockData, 0)); err == nil {
		t.Fatal("tampered ciphertext accepted")
	}
}

func TestHeaderUnwrap(t *testing.T) {
	cfg := newCfg(t)
	fc, hdr, err := cfg.NewFile(ScopeManifest)
	if err != nil {
		t.Fatal(err)
	}
	// roundtrip
	fc2, err := cfg.OpenFile(hdr, ScopeManifest)
	if err != nil {
		t.Fatal(err)
	}
	blob := fc2.Seal([]byte("x"), nil)
	if _, err := fc.Open(blob, nil); err != nil {
		t.Fatal(err)
	}
	// wrong scope refused
	if _, err := cfg.OpenFile(hdr, ScopeWAL); err == nil {
		t.Fatal("scope mismatch accepted")
	}
	// wrong key refused with ErrWrongKey
	other, _ := NewConfig([]byte("a completely different key"))
	if _, err := other.OpenFile(hdr, ScopeManifest); !errors.Is(err, ErrWrongKey) {
		t.Fatalf("want ErrWrongKey, got %v", err)
	}
	// no key: ErrEncrypted
	if _, err := (*Config)(nil).OpenFile(hdr, ScopeManifest); !errors.Is(err, ErrEncrypted) {
		t.Fatalf("want ErrEncrypted, got %v", err)
	}
	// different keys produce different fingerprints
	if cfg.KeyID() == other.KeyID() {
		t.Fatal("key fingerprints collide")
	}
}

func TestShortMaterial(t *testing.T) {
	if _, err := NewConfig([]byte("short")); err == nil {
		t.Fatal("short material accepted")
	}
}
