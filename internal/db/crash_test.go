package db

import (
	"bufio"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"
)

// The kill -9 crash harness. A child process writes durable puts in a
// fixed order, journalling each operation to an intent log (fsynced
// BEFORE the Put is issued) and a done log (fsynced AFTER Put returns).
// The parent SIGKILLs the child mid-run, reopens the database and
// checks the strongest guarantee a kill -9 test can make:
//
//   1. the database opens cleanly and replays without error,
//   2. every op whose Put returned (done log) is durable,
//   3. nothing outside the intent log is visible, and
//   4. the recovered state equals SOME prefix of the intent log
//      (never a torn, reordered or half-applied mix).
//
// kill -9 does not drop the page cache, so this harness exercises torn
// writes, WAL replay and recovery; it cannot prove power-loss
// durability. It is the same class of test bbolt and pebble run.
func TestMain(m *testing.M) {
	if os.Getenv("FLINT_CRASH_CHILD") == "1" {
		parts := strings.Split(os.Getenv("FLINT_CRASH_SPEC"), "|")
		crashChild(parts[0], parts[1], parts[2], parts[3])
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func crashChild(dbDir, intentPath, donePath, keySpanStr string) {
	die := func(stage string, err error) {
		fmt.Fprintf(os.Stderr, "crash-child %s: %v\n", stage, err)
		os.Exit(1)
	}
	keySpan, _ := strconv.Atoi(keySpanStr)
	d, err := Open(Options{Dir: dbDir})
	if err != nil {
		die("open", err)
	}
	intent, err := os.OpenFile(intentPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		die("intent", err)
	}
	done, err := os.OpenFile(donePath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
	if err != nil {
		die("done", err)
	}
	for i := 0; i < 1<<20; i++ {
		key := fmt.Sprintf("k%06d", i%keySpan)
		val := fmt.Sprintf("v%010d", i)
		fmt.Fprintf(intent, "%d %s %s\n", i, key, val)
		if err := intent.Sync(); err != nil {
			die("intent-sync", err)
		}
		if err := d.Put([]byte(key), []byte(val)); err != nil {
			die("put", err)
		}
		fmt.Fprintf(done, "%d\n", i)
		if err := done.Sync(); err != nil {
			die("done-sync", err)
		}
	}
}

// readLines returns only complete (newline-terminated) lines, so a torn
// final write killed mid-flight is dropped rather than parsed.
func readLines(path string) []string {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil
	}
	s := string(raw)
	if !strings.HasSuffix(s, "\n") {
		if i := strings.LastIndexByte(s, '\n'); i >= 0 {
			s = s[:i+1]
		} else {
			return nil
		}
	}
	var out []string
	sc := bufio.NewScanner(strings.NewReader(s))
	for sc.Scan() {
		out = append(out, sc.Text())
	}
	return out
}

type crashOp struct{ key, val string }

func TestCrashKill9(t *testing.T) {
	if testing.Short() {
		t.Skip("crash harness skipped in -short")
	}
	trials := []struct {
		delay   time.Duration
		keySpan int
	}{
		{120 * time.Millisecond, 7},
		{250 * time.Millisecond, 7},
		{400 * time.Millisecond, 31},
		{600 * time.Millisecond, 64},
		{600 * time.Millisecond, 64},
	}
	for _, tr := range trials {
		tr := tr
		t.Run(fmt.Sprintf("kill%v_keys%d", tr.delay, tr.keySpan), func(t *testing.T) {
			base := t.TempDir()
			dbDir := filepath.Join(base, "data")
			intentPath := filepath.Join(base, "intent.log")
			donePath := filepath.Join(base, "done.log")

			cmd := exec.Command(os.Args[0])
			cmd.Env = append(os.Environ(),
				"FLINT_CRASH_CHILD=1",
				"FLINT_CRASH_SPEC="+strings.Join([]string{
					dbDir, intentPath, donePath, strconv.Itoa(tr.keySpan)}, "|"),
			)
			cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
			if err := cmd.Start(); err != nil {
				t.Fatalf("spawn child: %v", err)
			}
			time.Sleep(tr.delay)
			_ = cmd.Process.Kill() // SIGKILL, no cleanup, no shutdown path
			cmd.Wait()

			var ops []crashOp
			for _, line := range readLines(intentPath) {
				f := strings.SplitN(line, " ", 3)
				if len(f) != 3 {
					t.Fatalf("bad intent line %q", line)
				}
				ops = append(ops, crashOp{key: f[1], val: f[2]})
			}
			maxDone := -1
			for _, line := range readLines(donePath) {
				n, err := strconv.Atoi(strings.TrimSpace(line))
				if err != nil {
					t.Fatalf("bad done line %q", line)
				}
				if n > maxDone {
					maxDone = n
				}
			}
			if len(ops) == 0 || maxDone < 0 {
				t.Fatalf("child wrote no journaled ops in %v: intent=%d done=%d", tr.delay, len(ops), maxDone+1)
			}
			if maxDone >= len(ops) {
				t.Fatalf("done log ahead of intent log: %d vs %d", maxDone+1, len(ops))
			}

			d, err := Open(Options{Dir: dbDir})
			if err != nil {
				t.Fatalf("reopen after kill -9: %v", err)
			}
			defer d.Close()

			observed := make([]string, tr.keySpan)
			missing := make([]bool, tr.keySpan)
			for k := 0; k < tr.keySpan; k++ {
				key := fmt.Sprintf("k%06d", k)
				v, err := d.Get([]byte(key))
				switch {
				case err == nil:
					observed[k] = string(v)
				case err == ErrNotFound:
					missing[k] = true
				default:
					t.Fatalf("get %s after reopen: %v", key, err)
				}
			}

			// Walk prefixes of the intent log; the recovered state must
			// equal apply(ops[:P]) for some P that covers every done op.
			state := make(map[int]string)
			have := make(map[int]bool)
			matched := -1
			for P := 0; P <= len(ops); P++ {
				if P >= maxDone+1 && prefixMatches(state, have, observed, missing) {
					matched = P
					break
				}
				if P == len(ops) {
					break
				}
				k := keyIndex(ops[P].key)
				state[k] = ops[P].val
				have[k] = true
			}
			if matched < 0 {
				t.Fatalf("recovered state matches no prefix of the intent log (ops=%d done=%d): %v",
					len(ops), maxDone+1, summarize(observed, missing))
			}
		})
	}
}

func keyIndex(key string) int {
	n, _ := strconv.Atoi(key[1:])
	return n
}

func prefixMatches(state map[int]string, have map[int]bool, observed []string, missing []bool) bool {
	for k := range observed {
		switch {
		case have[k]:
			if missing[k] || observed[k] != state[k] {
				return false
			}
		default:
			if !missing[k] {
				return false
			}
		}
	}
	return true
}

func summarize(observed []string, missing []bool) string {
	var parts []string
	for k := range observed {
		if missing[k] {
			parts = append(parts, "nil")
		} else {
			parts = append(parts, observed[k])
		}
	}
	return strings.Join(parts, ",")
}
