package faze

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"gitlab.com/emperormk01/faze/internal/encrypt"
)

func keyConfig(t *testing.T, secret string) *encrypt.Config {
	t.Helper()
	cfg, err := encrypt.NewConfig([]byte(secret))
	if err != nil {
		t.Fatal(err)
	}
	return cfg
}

func kN(i int) []byte { return []byte(fmt.Sprintf("k%03d", i)) }

// EncryptedAtRest: a database opened with a key writes every file sealed
// under it; the plaintext is never on disk, and a reopen with the same
// key reads everything back.
func TestEncryptedAtRest(t *testing.T) {
	dir := t.TempDir()
	cfg := keyConfig(t, "correct horse battery staple")
	d := openTestDB(t, dir, func(o *Options) { o.Encryption = cfg; o.MemTableSize = 2048 })
	putN(t, d, 500)
	val := []byte("secret-value-never-on-disk-plaintext")
	if err := d.Put([]byte("secret"), val); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	// no plaintext anywhere on disk
	var checked int
	err := filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if bytes.Contains(b, val) || bytes.Contains(b, []byte("secret")) {
			t.Errorf("%s contains plaintext", filepath.Base(path))
		}
		checked++
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if checked < 3 {
		t.Fatalf("checked %d files, want more", checked)
	}

	d2, err := Open(Options{Dir: dir, Encryption: cfg})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer d2.Close()
	got, err := d2.Get([]byte("secret"))
	if err != nil || string(got) != string(val) {
		t.Fatalf("get after reopen: %q, %v", got, err)
	}
	ents, err := d2.Scan(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(ents) != 501 {
		t.Fatalf("scan got %d entries, want 501", len(ents))
	}
}

// EncryptedNoKey / EncryptedWrongKey: opening without a key is refused
// (ErrEncrypted), with the wrong key refused with ErrWrongKey.
func TestEncryptedKeyRefusals(t *testing.T) {
	dir := t.TempDir()
	cfg := keyConfig(t, "the right key")
	d := openTestDB(t, dir, func(o *Options) { o.Encryption = cfg })
	putN(t, d, 100)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	if _, err := Open(Options{Dir: dir}); !errors.Is(err, ErrEncrypted) {
		t.Fatalf("no key: %v (want ErrEncrypted)", err)
	}
	wrong := keyConfig(t, "the wrong key")
	if _, err := Open(Options{Dir: dir, Encryption: wrong}); !errors.Is(err, ErrWrongKey) {
		t.Fatalf("wrong key: %v (want ErrWrongKey)", err)
	}
}

// EncryptedMixedLegacy: a database written plaintext stays readable when
// it is later opened with a key; existing files remain plaintext, new
// files are sealed.
func TestEncryptedMixedLegacy(t *testing.T) {
	dir := t.TempDir()
	d := openTestDB(t, dir, func(o *Options) { o.MemTableSize = 2048 })
	putN(t, d, 400) // force at least one flushed SST
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	cfg := keyConfig(t, "late migration key")
	d2, err := Open(Options{Dir: dir, Encryption: cfg, MemTableSize: 2048})
	if err != nil {
		t.Fatalf("open plaintext db with key: %v", err)
	}
	if err := d2.Put([]byte("new"), []byte("sealed")); err != nil {
		t.Fatal(err)
	}
	if err := d2.Close(); err != nil {
		t.Fatal(err)
	}

	// the old plaintext SST must still contain its plaintext values
	found := false
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if !strings.HasSuffix(e.Name(), ".sst") {
			continue
		}
		b, _ := os.ReadFile(filepath.Join(dir, e.Name()))
		if bytes.Contains(b, []byte("v000")) {
			found = true
		}
	}
	if !found {
		t.Error("legacy plaintext SST was rewritten during open")
	}

	// and the database still opens with the key, old and new data intact
	d3, err := Open(Options{Dir: dir, Encryption: cfg})
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer d3.Close()
	if got, err := d3.Get([]byte("new")); err != nil || string(got) != "sealed" {
		t.Fatalf("new key write: %q, %v", got, err)
	}
	if got, err := d3.Get(kN(5)); err != nil || string(got) != "v005" {
		t.Fatalf("legacy read through encrypted db: %q, %v", got, err)
	}
}

// EncryptedCrashRecovery: records committed to the WAL before an
// unclean stop are replayed and decryptable after reopen.
func TestEncryptedCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	cfg := keyConfig(t, "crash key")
	d := openTestDB(t, dir, func(o *Options) { o.Encryption = cfg })
	putN(t, d, 200)
	// simulate a crash: abandon the handle without Close so the WAL
	// still holds unreplayed records
	os.Remove(filepath.Join(dir, "LOCK"))

	d2, err := Open(Options{Dir: dir, Encryption: cfg})
	if err != nil {
		t.Fatalf("reopen after crash: %v", err)
	}
	defer d2.Close()
	if got, err := d2.Get(kN(199)); err != nil || string(got) != fmt.Sprintf("v%03d", 199) {
		t.Fatalf("replayed record: %q, %v", got, err)
	}
}

// EncryptedBackupRestore: a backup of an encrypted database restores
// and opens only under the same key.
func TestEncryptedBackupRestore(t *testing.T) {
	dir := t.TempDir()
	cfg := keyConfig(t, "backup key")
	d := openTestDB(t, dir, func(o *Options) { o.Encryption = cfg })
	putN(t, d, 300)
	bdir := filepath.Join(dir, "..", "backup")
	if err := d.Backup(bdir); err != nil {
		t.Fatal(err)
	}
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	ndir := filepath.Join(dir, "..", "restored")
	if _, err := Restore(bdir, ndir, Options{Encryption: cfg}); err != nil {
		t.Fatalf("restore: %v", err)
	}
	d2, err := Open(Options{Dir: ndir, Encryption: cfg})
	if err != nil {
		t.Fatalf("open restored: %v", err)
	}
	defer d2.Close()
	if got, err := d2.Get(kN(42)); err != nil || string(got) != fmt.Sprintf("v%03d", 42) {
		t.Fatalf("restored read: %q, %v", got, err)
	}
	if _, err := Open(Options{Dir: ndir}); !errors.Is(err, ErrEncrypted) {
		t.Fatalf("restored without key: %v (want ErrEncrypted)", err)
	}
}

// EncryptedVerify: Verify on an encrypted directory passes with the
// right key and flags the manifest under the wrong one.
func TestEncryptedVerify(t *testing.T) {
	dir := t.TempDir()
	cfg := keyConfig(t, "verify key")
	d := openTestDB(t, dir, func(o *Options) { o.Encryption = cfg; o.MemTableSize = 2048 })
	putN(t, d, 100)
	if err := d.Close(); err != nil {
		t.Fatal(err)
	}

	sts, err := Verify(dir, cfg)
	if err != nil {
		t.Fatal(err)
	}
	for _, s := range sts {
		if !s.OK {
			t.Errorf("%s failed verify: %v", s.Name, s.Err)
		}
	}
	if len(sts) < 3 {
		t.Fatalf("verified %d files, want more", len(sts))
	}

	sts, err = Verify(dir, keyConfig(t, "other key"))
	if err != nil {
		t.Fatal(err)
	}
	bad := 0
	for _, s := range sts {
		if !s.OK {
			bad++
		}
	}
	if bad == 0 {
		t.Error("wrong-key verify found no failures")
	}
}
