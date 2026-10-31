// Command flint is a CLI and demo driver for the flint LSM key/value engine.
package main

import (
	"encoding/binary"
	"flag"
	"fmt"
	"math/rand"
	"os"
	"sort"
	"strconv"
	"time"

	"gitlab.com/emperormk01/flint/internal/db"
)

func main() {
	dir := flag.String("dir", "flint-data", "database directory")
	nosync := flag.Bool("nosync", false, "skip the per-commit fdatasync (faster, a crash can lose recent commits)")
	flag.Parse()
	args := flag.Args()
	if len(args) == 0 {
		usage()
	}
	if args[0] == "verify" {
		sts, err := db.Verify(*dir)
		fatal(err)
		bad := 0
		for _, st := range sts {
			switch {
			case st.Err != nil:
				fmt.Printf("FAIL %-16s %-9s %v\n", st.Name, st.Kind, st.Err)
				bad++
			default:
				note := ""
				if st.Note != "" {
					note = " (" + st.Note + ")"
				}
				fmt.Printf("ok   %-16s %-9s%s\n", st.Name, st.Kind, note)
			}
		}
		if bad > 0 {
			fmt.Printf("verify: %d file(s) failed\n", bad)
			os.Exit(1)
		}
		fmt.Println("verify: all files pass")
		return
	}

	d, err := db.Open(db.Options{Dir: *dir, NoSync: *nosync})
	fatal(err)
	defer d.Close()

	switch args[0] {
	case "put":
		need(args, 3)
		fatal(d.Put([]byte(args[1]), []byte(args[2])))
		fmt.Printf("ok %s\n", args[1])
	case "get":
		need(args, 2)
		v, err := d.Get([]byte(args[1]))
		if err == db.ErrNotFound {
			fmt.Println("not found")
			return
		}
		fatal(err)
		fmt.Println(string(v))
	case "delete":
		need(args, 2)
		fatal(d.Delete([]byte(args[1])))
		fmt.Printf("deleted %s\n", args[1])
	case "scan":
		need(args, 3)
		ents, err := d.Scan([]byte(args[1]), []byte(args[2]))
		fatal(err)
		for _, e := range ents {
			fmt.Printf("%s = %s\n", e.Key, e.Value)
		}
	case "stats":
		fmt.Print(d.Stats().String())
	case "backup":
		need(args, 2)
		start := time.Now()
		fatal(d.Backup(args[1]))
		fmt.Printf("backup written to %s in %s\n", args[1], time.Since(start).Round(time.Millisecond))
	case "restore":
		need(args, 3)
		nd, err := db.Restore(args[1], args[2], db.Options{Dir: args[2]})
		fatal(err)
		defer nd.Close()
		fmt.Println("restored; spot check:")
		ents, err := nd.Scan(nil, nil)
		fatal(err)
		fmt.Printf("%d keys visible\n", len(ents))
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

func runBench(d *db.DB, n int) {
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

func runDemo(d *db.DB) {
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

func usage() {
	fmt.Fprint(os.Stderr, `flint - a tiny LSM key/value database

  flint --dir DIR put KEY VALUE
  flint --dir DIR get KEY
  flint --dir DIR delete KEY
  flint --dir DIR scan START END
  flint --dir DIR stats
  flint --dir DIR backup DSTDIR
  flint --dir DIR restore BACKUPDIR NEWDIR
  flint --dir DIR bench N
  flint --dir DIR demo
`)
	os.Exit(2)
}

var _ = rand.Int
