package faze

// Growth recipe for the session-store work (run on demand, never in CI):
//
//	FAZE_GROWTH_BENCH=1 go test -run TestSessionGrowth -v .
//
// Seeds one session shaped like Ceraa's (a ~17 MB JSON record whose
// reasoning.text and model I/O fields dominate), saves the whole record
// every turn for a few hundred turns (the caller-side shape today),
// and watches two things: .sst bytes per turn and the heap cycle.
// Pass looks like disk staying near the live bytes instead of stacking
// copies, and the heap not cycling to its cap.

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"testing"
	"time"

	sstpkg "gitlab.com/emperormk01/faze/internal/sst"
)

// turnJSON is one turn of a session record, field mix matched to the
// live store: reasoning.text dominates, plus content, tool I/O and a
// checkpoint.
func turnJSON(i int) string {
	reasoning := strings.Repeat(fmt.Sprintf("step %d: weighed option branch %d against the prior plan, checked the failure mode, kept the safer path; ", i, i%7), 12)
	content := fmt.Sprintf("turn %d assistant reply: applied the plan, ran the checks, summarizing findings for the next turn.", i)
	tcalls := fmt.Sprintf(`[{"name":"edit_file","args":{"path":"src/session_store.go","old":"turn %d marker","new":"turn %d applied"}},{"name":"bash","args":{"cmd":"go test ./internal/session/..."}}]`, i, i)
	tresults := fmt.Sprintf(`[{"ok":true,"out":"tests passed (%d checks)","stderr":""},{"ok":true,"out":"patched, 2 files changed","stderr":""}]`, 12+i%5)
	return fmt.Sprintf(`{"seq":%d,"role":"assistant","content":%q,"reasoning":{"text":%q,"tokens":%d},"tool_calls":%s,"tool_results":%s,"checkpoint":{"seq":%d,"ts":"2026-11-12T04:%02d:00Z"}}`,
		i, content, reasoning, 900+i%300, tcalls, tresults, i, i%60)
}

// seedBlob builds the base record: ~sizeMB of turns under the same
// field mix, spliced together once.
func seedBlob(sizeMB int) []byte {
	var b strings.Builder
	b.WriteString(`{"session_id":"tg-1792771266377041490","created":"2026-11-11T09:00:00Z","summary":"long-running agent session","turns":[`)
	n := 0
	for b.Len() < sizeMB<<20 {
		if n > 0 {
			b.WriteByte(',')
		}
		b.WriteString(turnJSON(n))
		n++
	}
	b.WriteString(`],"folded":{"message_count":1037,"checkpoints":52}}`)
	return []byte(b.String())
}

// appendTurn splices one more turn into the turns array (the caller
// rewrites the whole record each turn; this keeps the test cheap).
func appendTurn(blob []byte, i int) []byte {
	marker := []byte(`],"folded":`)
	k := len(blob) - len(marker)
	turn := []byte("," + turnJSON(i))
	out := make([]byte, 0, len(blob)+len(turn))
	out = append(out, blob[:k]...)
	out = append(out, turn...)
	out = append(out, blob[k:]...)
	return out
}

// saveLikeCeraa mirrors fazeStorage.Save: whole record under the
// session key, 8-byte mtime beside it.
func saveLikeCeraa(d *DB, id string, data []byte) error {
	meta := make([]byte, 8)
	binary.BigEndian.PutUint64(meta, uint64(time.Now().UnixNano()))
	txn := d.NewTxn()
	txn.Set([]byte("sess\x00"+id), data)
	txn.Set([]byte("smt\x00"+id), meta)
	return txn.Commit()
}

type growthSample struct {
	turn    int
	sst     int64
	wal     int64
	newSST  int64 // bytes laid down this turn (new files)
	heapKB  uint64
	heapSys uint64
	rssKB   uint64
	memKB   uint64 // engine memtable bytes (from Stats)
	readers int    // open SST readers held in the engine's cache
	unclosd int64  // readers finalized without Close (a Close leak)
	mapped  int64  // open readers' total file bytes (held open, served by pread)
	fileRSS uint64 // resident file-backed pages, from /proc/self/maps
	anonRSS uint64 // resident anonymous pages (Go heap, stacks, arenas)
	numGC   uint32
}

// readerMap reports how many SST readers the engine has cached and the
// total bytes of the files behind them. Retired files keep their reader
// (and mmap) until Close, so this is the engine's own memory map.
func readerMap(d *DB) (int, int64) {
	d.readerMu.RLock()
	defer d.readerMu.RUnlock()
	var n int
	var bytes int64
	for name := range d.readers {
		n++
		if fi, err := os.Stat(filepath.Join(d.opts.Dir, name)); err == nil {
			bytes += fi.Size()
		}
	}
	return n, bytes
}

// dumpTopMappings prints the process's largest resident mappings by
// file, so a file-backed climb names itself.
func dumpTopMappings() {
	b, err := os.ReadFile("/proc/self/smaps")
	if err != nil {
		return
	}
	type row struct {
		kb   uint64
		name string
	}
	m := map[string]*row{}
	var cur string
	for _, line := range strings.Split(string(b), "\n") {
		if len(line) > 0 && (line[0] >= '0' && line[0] <= '9' || line[0] == line[0] && strings.Contains(line, "-") && strings.Contains(line, "x")) {
			parts := strings.SplitN(line, " ", 6)
			cur = "[anon]"
			if len(parts) >= 6 {
				cur = strings.TrimSuffix(parts[5], " (deleted)")
				if !strings.Contains(cur, "/") && !strings.Contains(cur, "[") {
					cur = "[anon]"
				}
			}
		} else if strings.HasPrefix(line, "Rss:") {
			var kb uint64
			if _, e := fmt.Sscanf(line, "Rss: %d kB", &kb); e == nil {
				r := m[cur]
				if r == nil {
					r = &row{name: cur}
					m[cur] = r
				}
				r.kb += kb
			}
		}
	}
	var list []row
	for _, v := range m {
		list = append(list, *v)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].kb > list[j].kb })
	fmt.Fprintf(os.Stderr, "TOP MAPPINGS (top 10 of %d by resident):\n", len(list))
	for i, r := range list {
		if i >= 10 {
			break
		}
		fmt.Fprintf(os.Stderr, "  %8.1f MB  %s\n", float64(r.kb)/(1<<10), r.name)
	}
}

// memMapRSS splits the process's resident set into file-backed and
// anonymous pages, straight from /proc/self/smaps. The split tells a
// memory climb apart: file-backed growth is mmap'd files, anonymous
// growth is the Go runtime.
func memMapRSS() (fileKB, anonKB uint64) {
	b, err := os.ReadFile("/proc/self/smaps")
	if err != nil {
		return 0, 0
	}
	page := uint64(os.Getpagesize())
	isFile := false
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, "Rss:") {
			var kb uint64
			if n, _ := fmt.Sscanf(line, "Rss: %d kB", &kb); n == 1 {
				if isFile {
					fileKB += kb
				} else {
					anonKB += kb
				}
			}
			continue
		}
		parts := strings.SplitN(line, " ", 2)
		if len(parts) < 2 || !strings.Contains(parts[0], "-") {
			continue
		}
		isFile = strings.Contains(parts[1], "/") && !strings.Contains(parts[1], "[")
	}
	_ = page
	return
}

// rssKB reads the process resident set size.
func rssKB() uint64 {
	b, err := os.ReadFile("/proc/self/statm")
	if err != nil {
		return 0
	}
	var total, res uint64
	fmt.Sscanf(string(b), "%d %d", &total, &res)
	return res * uint64(os.Getpagesize()) >> 10
}

func dirSizes(dir string) (sst, wal int64, files map[string]int64) {
	files = map[string]int64{}
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if i, err := e.Info(); err == nil {
			if strings.HasSuffix(e.Name(), ".sst") {
				sst += i.Size()
				files[e.Name()] = i.Size()
			} else if e.Name() == "wal.log" {
				wal = i.Size()
			}
		}
	}
	return sst, wal, files
}

func TestSessionGrowth(t *testing.T) {
	if os.Getenv("FAZE_GROWTH_BENCH") == "" {
		t.Skip("growth recipe: set FAZE_GROWTH_BENCH=1 to run")
	}
	turns := 200
	if v := os.Getenv("FAZE_GROWTH_TURNS"); v != "" {
		fmt.Sscanf(v, "%d", &turns)
	}
	dir := t.TempDir()
	d, err := Open(Options{Dir: dir, NoSync: true})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	blob := seedBlob(17) // ~17 MB, Ceraa's field mix
	if len(blob) < 16<<20 {
		t.Fatalf("seed blob only %d bytes", len(blob))
	}
	t.Logf("seed blob: %.1f MB, %d turns", float64(len(blob))/(1<<20), strings.Count(string(blob), "\"role\":\"assistant\""))

	var samples []growthSample
	prevFiles := map[string]int64{}
	var heapPeak, heapSysPeak uint64
	var totalNewSST int64
	start := time.Now()

	for i := 0; i < turns; i++ {
		blob = appendTurn(blob, 1000000+i)
		if err := saveLikeCeraa(d, "tg-1792771266377041490", blob); err != nil {
			t.Fatal(err)
		}
		sst, wal, files := dirSizes(dir)
		var newSST int64
		for name, sz := range files {
			if _, ok := prevFiles[name]; !ok {
				newSST += sz
			}
		}
		prevFiles = files
		totalNewSST += newSST
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		if m.HeapAlloc > heapPeak {
			heapPeak = m.HeapAlloc
		}
		if m.HeapSys > heapSysPeak {
			heapSysPeak = m.HeapSys
		}
		st := d.Stats()
		nr, mapped := readerMap(d)
		unclosed := sstpkg.UnclosedReaders()
		fileKB, anonKB := memMapRSS()
		s := growthSample{i + 1, sst, wal, newSST,
			m.HeapAlloc >> 10, m.HeapSys >> 10, rssKB(), uint64(st.MemtableBytes) >> 10,
			nr, unclosed, mapped, fileKB, anonKB, m.NumGC}
		samples = append(samples, s)
		fmt.Fprintf(os.Stderr, "turn %4d: sst %6.1f MB (+%5.1f)  wal %5.1f  heap %6.1f (sys %6.1f)  rss %6.1f (file %6.1f anon %6.1f)  memtable %5.1f  readers %3d unclosed %3d open %6.1f MB  gc %d\n",
			s.turn, float64(s.sst)/(1<<20), float64(s.newSST)/(1<<20), float64(s.wal)/(1<<20),
			float64(s.heapKB)/(1<<10), float64(s.heapSys)/(1<<10), float64(s.rssKB)/(1<<10),
			float64(s.fileRSS)/(1<<10), float64(s.anonRSS)/(1<<10),
			float64(s.memKB)/(1<<10), s.readers, s.unclosd, float64(s.mapped)/(1<<20), s.numGC)
	}

	// Report every 10th turn plus the first 5.
	for _, s := range samples {
		if s.turn <= 5 || s.turn%10 == 0 {
			t.Logf("turn %4d: sst %6.1f MB (+%5.1f)  wal %5.1f  heap %6.1f (sys %6.1f)  rss %6.1f  memtable %5.1f  gc %d",
				s.turn, float64(s.sst)/(1<<20), float64(s.newSST)/(1<<20), float64(s.wal)/(1<<20),
				float64(s.heapKB)/(1<<10), float64(s.heapSys)/(1<<10), float64(s.rssKB)/(1<<10),
				float64(s.memKB)/(1<<10), s.numGC)
		}
	}

	// Steady state: dir size over the last quarter of the run.
	var sum, peak int64
	n := 0
	for _, s := range samples[len(samples)*3/4:] {
		sum += s.sst
		n++
		if s.sst > peak {
			peak = s.sst
		}
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	t.Logf("SUMMARY live blob %.1f MB | steady dir mean %.1f MB peak %.1f MB | sst bytes/turn %.1f MB | heap peak %.1f MB sys %.1f MB | gc cycles %d total pauses %v | wall %v",
		float64(len(blob))/(1<<20), float64(sum/int64(n))/(1<<20), float64(peak)/(1<<20),
		float64(totalNewSST)/float64(turns)/(1<<20), float64(heapPeak)/(1<<20), float64(heapSysPeak)/(1<<20),
		m.NumGC, time.Duration(m.PauseTotalNs).Round(time.Millisecond), time.Since(start).Round(time.Second))

	// Heap slope: peaks early vs peaks late. A store whose heap cycles
	// to its cap shows the late peaks pinned at the cap.
	earlyPeak, latePeak := uint64(0), uint64(0)
	for _, s := range samples[:len(samples)/4] {
		if s.heapKB > earlyPeak {
			earlyPeak = s.heapKB
		}
	}
	for _, s := range samples[len(samples)*3/4:] {
		if s.heapKB > latePeak {
			latePeak = s.heapKB
		}
	}
	var rssPeak, memPeak, mappedPeak uint64
	var readersPeak int
	for _, s := range samples {
		if uint64(s.mapped) > mappedPeak {
			mappedPeak = uint64(s.mapped)
		}
		if s.readers > readersPeak {
			readersPeak = s.readers
		}
		if s.rssKB > rssPeak {
			rssPeak = s.rssKB
		}
		if s.memKB > memPeak {
			memPeak = s.memKB
		}
	}
	var filePeak, anonPeak uint64
	for _, s := range samples {
		if s.fileRSS > filePeak {
			filePeak = s.fileRSS
		}
		if s.anonRSS > anonPeak {
			anonPeak = s.anonRSS
		}
	}
	t.Logf("RAM MAP peak rss %.1f MB (file %.1f anon %.1f) | peak heap alloc %.1f MB sys %.1f MB | peak engine memtable %.1f MB | peak cached readers %d mapped %.1f MB | final heap alloc %.1f MB rss %.1f MB",
		float64(rssPeak)/(1<<10), float64(filePeak)/(1<<10), float64(anonPeak)/(1<<10),
		float64(heapPeak)/(1<<20), float64(heapSysPeak)/(1<<20),
		float64(memPeak)/(1<<10), readersPeak, float64(mappedPeak)/(1<<20),
		float64(m.HeapAlloc)/(1<<20), float64(rssKB())/(1<<10))
	dumpTopMappings()
	t.Logf("HEAP CYCLE early-quarter peak %.1f MB, late-quarter peak %.1f MB (ratio %.2f; ~1.0 means the heap plateaus, not climbs)",
		float64(earlyPeak)/(1<<10), float64(latePeak)/(1<<10), float64(latePeak)/float64(earlyPeak))
}

// headJSON is the stream head: a small current-state summary the
// caller rewrites every turn, the record faze streams keep small on
// purpose.
func headJSON(i int) []byte {
	return []byte(fmt.Sprintf(`{"session_id":"tg-1792771266377041490","turns_seen":%d,"summary":"agent session summary: plan applied, checks green, next step queued","recent":["t%d","t%d","t%d"],"folded":{"message_count":%d,"checkpoints":%d}}`,
		i, i-1, i-2, i-3, 1000+i, 50+i%10))
}

// TestSessionGrowthStreams is the same session store as
// TestSessionGrowth, written the way faze streams want it: each turn
// is its own Append record, the head is one small SetHead, and engine
// retention caps the turns. Run with FAZE_GROWTH_BENCH=1.
func TestSessionGrowthStreams(t *testing.T) {
	if os.Getenv("FAZE_GROWTH_BENCH") == "" {
		t.Skip("growth recipe: set FAZE_GROWTH_BENCH=1 to run")
	}
	turns := 400
	if v := os.Getenv("FAZE_GROWTH_TURNS"); v != "" {
		fmt.Sscanf(v, "%d", &turns)
	}
	dir := t.TempDir()
	// A small memtable forces regular flushes: at Ceraa's per-turn
	// sizes the default 4 MB table would never spill, and the point
	// of the recipe is the flush/compaction/reclaim path.
	d, err := Open(Options{Dir: dir, NoSync: true, RetentionInterval: 200 * time.Millisecond, StreamTurns: 150, MemTableSize: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	key := []byte("sess\x00tg-1792771266377041490")
	var samples []growthSample
	prevFiles := map[string]int64{}
	var heapPeak, heapSysPeak uint64
	var totalNewSST int64
	start := time.Now()

	for i := 0; i < turns; i++ {
		if err := d.Append(key, []byte(turnJSON(1000000+i))); err != nil {
			t.Fatal(err)
		}
		if err := d.SetHead(key, headJSON(i+1)); err != nil {
			t.Fatal(err)
		}
		sst, wal, files := dirSizes(dir)
		var newSST int64
		for name, sz := range files {
			if _, ok := prevFiles[name]; !ok {
				newSST += sz
			}
		}
		prevFiles = files
		totalNewSST += newSST
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		if m.HeapAlloc > heapPeak {
			heapPeak = m.HeapAlloc
		}
		if m.HeapSys > heapSysPeak {
			heapSysPeak = m.HeapSys
		}
		st := d.Stats()
		nr, mapped := readerMap(d)
		unclosed := sstpkg.UnclosedReaders()
		fileKB, anonKB := memMapRSS()
		s := growthSample{i + 1, sst, wal, newSST,
			m.HeapAlloc >> 10, m.HeapSys >> 10, rssKB(), uint64(st.MemtableBytes) >> 10,
			nr, unclosed, mapped, fileKB, anonKB, m.NumGC}
		samples = append(samples, s)
	}

	for _, s := range samples {
		if s.turn <= 5 || s.turn%10 == 0 {
			t.Logf("turn %4d: sst %6.1f MB (+%5.2f)  wal %5.1f  heap %6.1f (sys %6.1f)  rss %6.1f  memtable %5.1f  gc %d",
				s.turn, float64(s.sst)/(1<<20), float64(s.newSST)/(1<<20), float64(s.wal)/(1<<20),
				float64(s.heapKB)/(1<<10), float64(s.heapSys)/(1<<10), float64(s.rssKB)/(1<<10),
				float64(s.memKB)/(1<<10), s.numGC)
		}
	}

	var sum, peak int64
	n := 0
	for _, s := range samples[len(samples)*3/4:] {
		sum += s.sst
		n++
		if s.sst > peak {
			peak = s.sst
		}
	}
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	turns2, rerr := d.ReadTurns(key, 0)
	if rerr != nil {
		t.Fatal(rerr)
	}
	var live int64
	for _, v := range turns2 {
		live += int64(len(v))
	}
	if h, err := d.Head(key); err != nil {
		t.Fatal(err)
	} else {
		live += int64(len(h))
	}
	t.Logf("SUMMARY live turns %d + head (%.2f MB) | steady dir mean %.2f MB peak %.2f MB | sst bytes/turn %.2f MB | heap peak %.1f MB sys %.1f MB | gc cycles %d total pauses %v | wall %v",
		len(turns2), float64(live)/(1<<20), float64(sum/int64(n))/(1<<20), float64(peak)/(1<<20),
		float64(totalNewSST)/float64(turns)/(1<<20), float64(heapPeak)/(1<<20), float64(heapSysPeak)/(1<<20),
		m.NumGC, time.Duration(m.PauseTotalNs).Round(time.Millisecond), time.Since(start).Round(time.Second))

	earlyPeak, latePeak := uint64(0), uint64(0)
	for _, s := range samples[:len(samples)/4] {
		if s.heapKB > earlyPeak {
			earlyPeak = s.heapKB
		}
	}
	for _, s := range samples[len(samples)*3/4:] {
		if s.heapKB > latePeak {
			latePeak = s.heapKB
		}
	}
	var rssPeak, memPeak, mappedPeak uint64
	var readersPeak int
	var filePeak, anonPeak uint64
	for _, s := range samples {
		if uint64(s.mapped) > mappedPeak {
			mappedPeak = uint64(s.mapped)
		}
		if s.readers > readersPeak {
			readersPeak = s.readers
		}
		if s.rssKB > rssPeak {
			rssPeak = s.rssKB
		}
		if s.memKB > memPeak {
			memPeak = s.memKB
		}
		if s.fileRSS > filePeak {
			filePeak = s.fileRSS
		}
		if s.anonRSS > anonPeak {
			anonPeak = s.anonRSS
		}
	}
	t.Logf("RAM MAP peak rss %.1f MB (file %.1f anon %.1f) | peak heap alloc %.1f MB sys %.1f MB | peak engine memtable %.1f MB | peak cached readers %d mapped %.1f MB | final heap alloc %.1f MB rss %.1f MB",
		float64(rssPeak)/(1<<10), float64(filePeak)/(1<<10), float64(anonPeak)/(1<<10),
		float64(heapPeak)/(1<<20), float64(heapSysPeak)/(1<<20),
		float64(memPeak)/(1<<10), readersPeak, float64(mappedPeak)/(1<<20),
		float64(m.HeapAlloc)/(1<<20), float64(rssKB())/(1<<10))
	dumpTopMappings()
	t.Logf("HEAP CYCLE early-quarter peak %.1f MB, late-quarter peak %.1f MB (ratio %.2f; ~1.0 means the heap plateaus, not climbs)",
		float64(earlyPeak)/(1<<10), float64(latePeak)/(1<<10), float64(latePeak)/float64(earlyPeak))
}
