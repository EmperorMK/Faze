package faze

import (
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"gitlab.com/emperormk01/faze/internal/encrypt"
	"gitlab.com/emperormk01/faze/internal/sst"
	"gitlab.com/emperormk01/faze/internal/wal"
)

// FileStatus is one file's integrity result from Verify.
type FileStatus struct {
	Name string // file name within the data directory
	Kind string // "manifest", "sst" or "wal"
	OK   bool
	Note string
	Err  error
}

// Verify checks every file in the data directory without opening the
// database: the manifest, every SST (footer, index, per-block CRCs,
// bloom filter) including orphans on disk, and the WAL's replayable
// prefix. It never writes; run it on a quiescent database.
func Verify(dir string, cfg *encrypt.Config) ([]FileStatus, error) {
	var out []FileStatus
	seen := map[string]bool{}
	orphan := map[string]bool{}

	m, err := readManifest(dir, cfg)
	if err != nil {
		out = append(out, FileStatus{Name: manifestName, Kind: "manifest", Err: err})
	} else {
		out = append(out, FileStatus{Name: manifestName, Kind: "manifest", OK: true})
		for _, files := range m.Levels {
			for _, f := range files {
				seen[f] = true
			}
		}
	}

	ents, err := os.ReadDir(dir)
	if err != nil {
		return out, err
	}
	var names []string
	for _, e := range ents {
		if strings.HasSuffix(e.Name(), ".sst") {
			if !seen[e.Name()] {
				orphan[e.Name()] = true
				seen[e.Name()] = true
			}
			names = append(names, e.Name())
		}
	}
	// manifest-listed files that are gone from disk are failures, not
	// absences
	if m != nil {
		for _, files := range m.Levels {
			for _, f := range files {
				if _, err := os.Stat(filepath.Join(dir, f)); err != nil {
					names = append(names, f)
				}
			}
		}
	}
	sort.Strings(names)

	reported := map[string]bool{}
	for _, name := range names {
		if reported[name] {
			continue
		}
		reported[name] = true
		st := FileStatus{Name: name, Kind: "sst"}
		p := filepath.Join(dir, name)
		if _, err := os.Stat(p); err != nil {
			st.Err = fmt.Errorf("listed in manifest: %w", err)
		} else if err := sst.VerifyFile(p, cfg); err != nil {
			st.Err = err
		} else {
			st.OK = true
			if orphan[name] {
				st.Note = "orphan (not in the manifest)"
			}
		}
		out = append(out, st)
	}

	walPath := wal.SegmentPath(dir)
	if _, err := os.Stat(walPath); err == nil {
		st := FileStatus{Name: filepath.Base(walPath), Kind: "wal"}
		recs, good, err := wal.Replay(walPath, cfg)
		size := walSize(walPath)
		switch {
		case err != nil:
			st.Err = err
		case good < size:
			st.OK = true
			st.Note = fmt.Sprintf("corrupt tail: %d of %d bytes replayable (%d records)", good, size, len(recs))
		default:
			st.OK = true
			st.Note = fmt.Sprintf("%d bytes, %d records", good, len(recs))
		}
		out = append(out, st)
	}
	return out, nil
}
