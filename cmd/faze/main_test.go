package main

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// buildCLI compiles the faze binary once for subprocess tests.
func buildCLI(t *testing.T) string {
	t.Helper()
	exe := filepath.Join(t.TempDir(), "faze")
	cmd := exec.Command(goutil(), "build", "-o", exe, ".")
	var errOut bytes.Buffer
	cmd.Stderr = &errOut
	if err := cmd.Run(); err != nil {
		t.Fatalf("build faze: %v: %s", err, errOut.String())
	}
	return exe
}

func goutil() string {
	if p, err := exec.LookPath("go"); err == nil {
		return p
	}
	return filepath.Join(runtime.GOROOT(), "bin", "go")
}

// runCLI runs one command and returns stdout, stderr and the exit code.
func runCLI(t *testing.T, exe, dir string, args ...string) (string, string, int) {
	t.Helper()
	var out, errOut bytes.Buffer
	cmd := exec.Command(exe, append([]string{"--dir", dir}, args...)...)
	cmd.Stdout = &out
	cmd.Stderr = &errOut
	code := 0
	if err := cmd.Run(); err != nil {
		ee, ok := err.(*exec.ExitError)
		if !ok {
			t.Fatalf("run %v: %v", args, err)
		}
		code = ee.ExitCode()
	}
	return out.String(), errOut.String(), code
}

func TestCLIEndToEnd(t *testing.T) {
	exe := buildCLI(t)
	dir := t.TempDir()

	if out, _, code := runCLI(t, exe, dir, "put", "alpha", "one"); code != 0 || out != "ok alpha\n" {
		t.Fatalf("put: code=%d out=%q", code, out)
	}
	if out, _, code := runCLI(t, exe, dir, "put", "beta", "two"); code != 0 || out != "ok beta\n" {
		t.Fatalf("put beta: code=%d out=%q", code, out)
	}
	if out, _, code := runCLI(t, exe, dir, "get", "alpha"); code != 0 || out != "one\n" {
		t.Fatalf("get: code=%d out=%q", code, out)
	}
	if out, _, code := runCLI(t, exe, dir, "get", "nope"); code != 1 || out != "not found\n" {
		t.Fatalf("get missing: code=%d out=%q", code, out)
	}
	if out, _, code := runCLI(t, exe, dir, "scan", "alpha", "betaz"); code != 0 ||
		out != "alpha = one\nbeta = two\n" {
		t.Fatalf("scan: code=%d out=%q", code, out)
	}
	if out, _, code := runCLI(t, exe, dir, "delete", "beta"); code != 0 || out != "deleted beta\n" {
		t.Fatalf("delete: code=%d out=%q", code, out)
	}
	if out, _, code := runCLI(t, exe, dir, "get", "beta"); code != 1 || out != "not found\n" {
		t.Fatalf("get after delete: code=%d out=%q", code, out)
	}

	bk := t.TempDir()
	if _, _, code := runCLI(t, exe, dir, "backup", bk); code != 0 {
		t.Fatalf("backup exited %d", code)
	}
	dst := t.TempDir()
	out, _, code := runCLI(t, exe, dir, "restore", bk, dst)
	if code != 0 || !strings.Contains(out, "1 keys visible") {
		t.Fatalf("restore: code=%d out=%q", code, out)
	}
	out, _, code = runCLI(t, exe, dst, "get", "alpha")
	if code != 0 || out != "one\n" {
		t.Fatalf("get from restore: code=%d out=%q", code, out)
	}
	out, _, code = runCLI(t, exe, dir, "verify")
	if code != 0 || !strings.Contains(out, "verify: all files pass") {
		t.Fatalf("verify: code=%d out=%q", code, out)
	}
}

func TestCLIJSONOutput(t *testing.T) {
	exe := buildCLI(t)
	dir := t.TempDir()

	out, _, code := runCLI(t, exe, dir, "-json", "put", "alpha", "one")
	var m map[string]any
	if code != 0 || json.Unmarshal([]byte(out), &m) != nil || m["ok"] != true {
		t.Fatalf("put -json: code=%d out=%q", code, out)
	}

	out, _, code = runCLI(t, exe, dir, "-json", "get", "alpha")
	if code != 0 || json.Unmarshal([]byte(out), &m) != nil ||
		m["found"] != true || m["value"] == nil {
		t.Fatalf("get -json: code=%d out=%q", code, out)
	}

	out, _, code = runCLI(t, exe, dir, "-json", "get", "nope")
	if code != 1 || json.Unmarshal([]byte(out), &m) != nil || m["found"] != false {
		t.Fatalf("get missing -json: code=%d out=%q", code, out)
	}

	if _, _, code := runCLI(t, exe, dir, "-json", "put", "beta", "two"); code != 0 {
		t.Fatal("put beta")
	}
	out, _, code = runCLI(t, exe, dir, "-json", "scan", "alpha", "betaz")
	if code != 0 || json.Unmarshal([]byte(out), &m) != nil || m["count"] != float64(2) {
		t.Fatalf("scan -json: code=%d out=%q", code, out)
	}

	out, _, code = runCLI(t, exe, dir, "-json", "stats")
	if code != 0 || json.Unmarshal([]byte(out), &m) != nil ||
		m["visible_seq"] == nil || m["levels"] == nil {
		t.Fatalf("stats -json: code=%d out=%q", code, out)
	}
}

func TestCLIArgErrors(t *testing.T) {
	exe := buildCLI(t)
	dir := t.TempDir()

	// put with a missing value exits 2
	if _, stderr, code := runCLI(t, exe, dir, "put", "onlykey"); code != 2 ||
		!strings.Contains(stderr, "missing arguments") {
		t.Fatalf("short put: code=%d stderr=%q", code, stderr)
	}
	// unknown subcommand prints usage and exits 2
	if _, stderr, code := runCLI(t, exe, dir, "frobnicate"); code != 2 ||
		!strings.Contains(stderr, "put KEY VALUE") {
		t.Fatalf("unknown cmd: code=%d stderr=%q", code, stderr)
	}
	// a bad profile exits 2
	if _, _, code := runCLI(t, exe, dir, "-profile", "turbo", "stats"); code != 2 {
		t.Fatalf("bad profile: code=%d", code)
	}
}

func TestEncRenders(t *testing.T) {
	if got := enc([]byte("hello")); got["v"] != "hello" || got["v_b64"] != nil {
		t.Fatalf("utf8: %v", got)
	}
	b := []byte{0xff, 0x00}
	got := enc(b)
	want := base64.StdEncoding.EncodeToString(b)
	if got["v_b64"] != want || got["v"] != nil {
		t.Fatalf("binary: %v", got)
	}
}

func TestLoadEncryptionKey(t *testing.T) {
	// empty keyenv disables the env fallback even when the default is set
	t.Setenv("FAZE_MASTER_KEY", "a long enough passphrase here")
	cfg, err := loadEncryptionKey("", "")
	if err != nil || cfg != nil {
		t.Fatalf("disabled env should be plaintext: %v %v", cfg, err)
	}

	// the default env var (flag default is FAZE_MASTER_KEY)
	cfg, err = loadEncryptionKey("", "FAZE_MASTER_KEY")
	if err != nil || cfg == nil {
		t.Fatalf("env key: %v %v", cfg, err)
	}

	// an unset env var is plaintext too
	t.Setenv("FAZE_MASTER_KEY", "")
	cfg, err = loadEncryptionKey("", "FAZE_MASTER_KEY")
	if err != nil || cfg != nil {
		t.Fatalf("unset env: %v %v", cfg, err)
	}

	// custom env name wins
	t.Setenv("MY_MASTER_KEY", "another long passphrase here")
	cfg, err = loadEncryptionKey("", "MY_MASTER_KEY")
	if err != nil || cfg == nil {
		t.Fatalf("custom env: %v %v", cfg, err)
	}

	// raw 32-byte keyfile
	f := filepath.Join(t.TempDir(), "key")
	raw := make([]byte, 32)
	for i := range raw {
		raw[i] = byte(i)
	}
	if err := os.WriteFile(f, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = loadEncryptionKey(f, "FAZE_MASTER_KEY")
	if err != nil || cfg == nil {
		t.Fatalf("raw keyfile: %v %v", cfg, err)
	}

	// passphrase keyfile is trimmed
	f2 := filepath.Join(t.TempDir(), "key2")
	if err := os.WriteFile(f2, []byte("  a long passphrase \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg, err = loadEncryptionKey(f2, "")
	if err != nil || cfg == nil {
		t.Fatalf("passphrase keyfile: %v %v", cfg, err)
	}

	// missing keyfile errors with the keyfile prefix
	if _, err := loadEncryptionKey(filepath.Join(t.TempDir(), "nope"), ""); err == nil ||
		!strings.Contains(err.Error(), "keyfile:") {
		t.Fatalf("missing keyfile: %v", err)
	}
}
