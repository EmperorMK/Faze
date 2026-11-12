// Command faze is a CLI and demo driver for the faze LSM key/value engine.
//
// Every data-reading subcommand accepts a -json flag that emits
// machine-readable output on stdout, for agents and scripts that would
// otherwise scrape text. JSON byte fields are emitted as strings when
// they are valid UTF-8 and as "<field>_b64" base64 fields otherwise,
// so binary keys and values survive the round trip.
package main

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	faze "gitlab.com/emperormk01/faze"
	"gitlab.com/emperormk01/faze/internal/encrypt"
)

func main() {
	dir := flag.String("dir", "faze-data", "database directory")
	nosync := flag.Bool("nosync", false, "skip the per-commit fdatasync (faster, a crash can lose recent commits)")
	profile := flag.String("profile", "", "tuning preset: balanced, hot-reads, bulk-ingest, low-memory (README, Tuning profiles)")
	jsonOut := flag.Bool("json", false, "emit machine-readable JSON on stdout (get, scan, stats, verify, put, delete)")
	keyfile := flag.String("keyfile", "", "file holding the encryption key (see README, Encryption at rest)")
	keyenv := flag.String("keyenv", "FAZE_MASTER_KEY", "name of the env var holding the encryption key; pass an empty value to disable the env fallback (keys only come from the keyfile)")
	flag.Parse()
	encCfg, err := loadEncryptionKey(*keyfile, *keyenv)
	if err != nil {
		fmt.Fprintln(os.Stderr, "faze:", err)
		os.Exit(2)
	}
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}
	if args[0] == "verify" {
		sts, err := faze.Verify(*dir, encCfg)
		fatal(err)
		bad := 0
		files := make([]map[string]any, 0, len(sts))
		for _, st := range sts {
			f := map[string]any{"name": st.Name, "kind": st.Kind, "ok": st.Err == nil}
			if st.Err != nil {
				f["error"] = st.Err.Error()
				bad++
			}
			if st.Note != "" {
				f["note"] = st.Note
			}
			files = append(files, f)
			if *jsonOut {
				continue
			}
			if st.Err != nil {
				fmt.Printf("FAIL %-16s %-9s %v\n", st.Name, st.Kind, st.Err)
			} else {
				note := ""
				if st.Note != "" {
					note = " (" + st.Note + ")"
				}
				fmt.Printf("ok   %-16s %-9s%s\n", st.Name, st.Kind, note)
			}
		}
		if *jsonOut {
			emit(map[string]any{"ok": bad == 0, "bad": bad, "files": files})
			return
		}
		if bad > 0 {
			fmt.Printf("verify: %d file(s) failed\n", bad)
			os.Exit(1)
		}
		fmt.Println("verify: all files pass")
		return
	}

	opts := faze.Options{Dir: *dir, NoSync: *nosync, Encryption: encCfg}
	if *profile != "" {
		if err := opts.ApplyProfile(faze.Profile(*profile)); err != nil {
			fmt.Fprintln(os.Stderr, "faze:", err)
			os.Exit(2)
		}
	}
	d, err := faze.Open(opts)
	fatal(err)
	defer d.Close()

	switch args[0] {
	case "put":
		need(args, 3)
		fatal(d.Put([]byte(args[1]), []byte(args[2])))
		if *jsonOut {
			emit(map[string]any{"ok": true, "key": enc([]byte(args[1]))})
		} else {
			fmt.Printf("ok %s\n", args[1])
		}
	case "get":
		need(args, 2)
		v, err := d.Get([]byte(args[1]))
		if *jsonOut {
			switch {
			case err == nil:
				emit(map[string]any{"found": true, "key": enc([]byte(args[1])), "value": enc(v)})
			case err == faze.ErrNotFound:
				emit(map[string]any{"found": false, "key": enc([]byte(args[1]))})
			default:
				fatal(err)
			}
			if err != nil {
				os.Exit(1) // a miss is a miss in every mode
			}
			return
		}
		if err == faze.ErrNotFound {
			fmt.Println("not found")
			os.Exit(1)
		}
		fatal(err)
		fmt.Println(string(v))
	case "delete":
		need(args, 2)
		fatal(d.Delete([]byte(args[1])))
		if *jsonOut {
			emit(map[string]any{"ok": true, "key": enc([]byte(args[1]))})
		} else {
			fmt.Printf("deleted %s\n", args[1])
		}
	case "scan":
		need(args, 3)
		ents, err := d.Scan([]byte(args[1]), []byte(args[2]))
		fatal(err)
		if *jsonOut {
			entries := make([]map[string]any, 0, len(ents))
			for _, e := range ents {
				entries = append(entries, map[string]any{"key": enc(e.Key), "value": enc(e.Value)})
			}
			emit(map[string]any{"count": len(ents), "entries": entries})
			return
		}
		for _, e := range ents {
			fmt.Printf("%s = %s\n", e.Key, e.Value)
		}
	case "stats":
		st := d.Stats()
		if *jsonOut {
			levels := make([]map[string]any, 0, len(st.Levels))
			for _, l := range st.Levels {
				levels = append(levels, map[string]any{"level": l.Level, "files": l.Files, "bytes": l.Bytes})
			}
			emit(map[string]any{"levels": levels, "wal_bytes": st.WALBytes,
				"memtable_bytes": st.MemtableBytes, "visible_seq": st.VisibleSeq,
				"l0_files": st.L0Files, "compact_pending": st.CompactPending,
				"oldest_snapshot_seq": st.OldestSnapshotSeq,
				"tombstones":          st.Tombstones, "tombstone_bytes": st.TombstoneBytes})
			return
		}
		fmt.Print(st.String())
	case "backup":
		need(args, 2)
		start := time.Now()
		fatal(d.Backup(args[1]))
		fmt.Printf("backup written to %s in %s\n", args[1], time.Since(start).Round(time.Millisecond))
	case "restore":
		need(args, 3)
		nd, err := faze.Restore(args[1], args[2], faze.Options{Dir: args[2], Encryption: encCfg})
		fatal(err)
		defer nd.Close()
		fmt.Println("restored; spot check:")
		ents, err := nd.Scan(nil, nil)
		fatal(err)
		fmt.Printf("%d keys visible\n", len(ents))
	case "compact":
		if len(args) == 2 && args[1] == "--full" {
			d.CompactFull()
			fmt.Println("compacted every level down to the bottom")
			return
		}
		usage()
	case "bench":
		need(args, 2)
		n, err := strconv.Atoi(args[1])
		fatal(err)
		runBench(d, n)
	case "demo":
		runDemo(d)
	default:
		usage()
	}
}

// enc renders a byte field for JSON: a string when the bytes are valid
// UTF-8, a base64 "<name>_b64" field otherwise. Callers merge the
// returned map under the field name.
func enc(b []byte) map[string]any {
	if utf8.Valid(b) {
		return map[string]any{"v": string(b)}
	}
	return map[string]any{"v_b64": base64.StdEncoding.EncodeToString(b)}
}

func emit(v any) {
	buf, err := json.Marshal(v)
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
	fmt.Println(string(buf))
}

func runBench(d *faze.DB, n int) {
	// Sequential writes, then point reads, then range scan.
	keys := make([][]byte, n)
	for i := 0; i < n; i++ {
		k := make([]byte, 16)
		binary.BigEndian.PutUint64(k, uint64(i))
		keys[i] = k
	}
	start := time.Now()
	for _, k := range keys {
		fatal(d.Put(k, k))
	}
	wt := time.Since(start)
	rand.Shuffle(n, func(i, j int) { keys[i], keys[j] = keys[j], keys[i] })
	start = time.Now()
	for _, k := range keys {
		_, err := d.Get(k)
		fatal(err)
	}
	rt := time.Since(start)
	start = time.Now()
	ents, err := d.Scan(nil, nil)
	fatal(err)
	st := time.Since(start)
	fmt.Printf("writes: %d in %s (%.0f ops/s)\n", n, wt.Round(time.Millisecond), float64(n)/wt.Seconds())
	fmt.Printf("reads:  %d in %s (%.0f ops/s)\n", n, rt.Round(time.Millisecond), float64(n)/rt.Seconds())
	fmt.Printf("scan:   %d keys in %s\n", len(ents), st.Round(time.Millisecond))
	fmt.Print(d.Stats().String())
}

func runDemo(d *faze.DB) {
	for i := 0; i < 20000; i++ {
		k := []byte(fmt.Sprintf("user:%06d", i))
		fatal(d.Put(k, []byte(fmt.Sprintf("value-%d", i))))
	}
	ents, _ := d.Scan([]byte("user:000100"), []byte("user:000105"))
	for _, e := range ents {
		fmt.Printf("%s = %s\n", e.Key, e.Value)
	}
	t := d.NewTxn()
	v, err := t.Get([]byte("user:000007"))
	fatal(err)
	fmt.Printf("txn read: %s\n", v)
	t.Set([]byte("user:000007"), []byte("value-7-updated"))
	fatal(t.Commit())
	v2, _ := d.Get([]byte("user:000007"))
	fmt.Printf("after commit: %s\n", v2)
	fmt.Print(d.Stats().String())
}

func need(args []string, n int) {
	if len(args) < n {
		fmt.Fprintf(os.Stderr, "missing arguments for %q\n", args[0])
		os.Exit(2)
	}
}

func fatal(err error) {
	if err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

var _ = sort.Strings

// loadEncryptionKey resolves the master key from -keyfile or an
// environment variable. The env source is customizable: -keyenv names
// the variable (flag default FAZE_MASTER_KEY); pass -keyenv "" to disable
// the env fallback so keys only ever come from the keyfile. nil
// (plaintext mode) is valid. The file may hold raw 32-byte key
// material or any passphrase; both are normalized through the engine's
// key derivation.
func loadEncryptionKey(path, envName string) (*encrypt.Config, error) {
	var material []byte
	switch {
	case path != "":
		b, err := os.ReadFile(path)
		if err != nil {
			return nil, fmt.Errorf("keyfile: %w", err)
		}
		if len(b) == 32 {
			material = b
		} else {
			material = []byte(strings.TrimSpace(string(b)))
		}
	default:
		if env := os.Getenv(envName); env != "" {
			material = []byte(env)
		}
	}
	if material == nil {
		return nil, nil
	}
	cfg, err := encrypt.NewConfig(material)
	if err != nil {
		return nil, fmt.Errorf("encryption key: %w", err)
	}
	return cfg, nil
}

func usage() {
	fmt.Fprint(os.Stderr, `faze - a tiny LSM key/value database

  faze --dir DIR put KEY VALUE
  faze --dir DIR get KEY
  faze --dir DIR delete KEY
  faze --dir DIR scan START END
  faze --dir DIR stats
  faze --dir DIR compact --full   compact every level down to the bottom
  faze --dir DIR backup DSTDIR
  faze --dir DIR restore BACKUPDIR NEWDIR
  faze --dir DIR bench N
  faze --dir DIR demo

  pass --keyfile FILE (or set FAZE_MASTER_KEY) with any command on an
  encrypted database; a database opened with encryption enabled writes
  every file sealed under that key.

  add -json to get, scan, stats, put and delete for machine-readable
  output on stdout (agents and scripts); binary keys/values are emitted
  as base64 "<field>_b64" fields.
`)
	os.Exit(2)
}

var _ = rand.Int
