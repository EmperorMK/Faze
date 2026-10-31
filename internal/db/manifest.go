package db

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

// manifestVersion is the on-disk manifest format this build writes and
// reads. A manifest from a newer format version is refused with
// ErrFormat rather than misread.
const manifestVersion = 1

// manifest is the durable catalog of the LSM tree: which files belong to
// which level and the highest sequence number ever assigned.
type manifest struct {
	Version    int        `json:"version"`
	NextFileID uint64     `json:"next_file_id"`
	Levels     [][]string `json:"levels"`      // levels[0] = L0 (overlapping), levels[n] = Ln
	MaxSeq     uint64     `json:"max_seq"`     // highest seq flushed or replayed
}

const manifestName = "MANIFEST"

func readManifest(dir string) (*manifest, error) {
	b, err := os.ReadFile(filepath.Join(dir, manifestName))
	if os.IsNotExist(err) {
		return &manifest{Version: manifestVersion, Levels: make([][]string, 1)}, nil
	}
	if err != nil {
		return nil, err
	}
	var m manifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, err
	}
	if m.Version > manifestVersion {
		return nil, fmt.Errorf("flint: manifest format version %d is newer than this build (%d): %w", m.Version, manifestVersion, ErrFormat)
	}
	if m.Version != manifestVersion {
		return nil, fmt.Errorf("flint: manifest version %d invalid", m.Version)
	}
	for len(m.Levels) == 0 {
		m.Levels = [][]string{{}}
	}
	return &m, nil
}

// writeManifest atomically replaces the manifest (tmp file + rename).
func writeManifest(dir string, m *manifest) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, manifestName+".tmp")
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, filepath.Join(dir, manifestName)); err != nil {
		return err
	}
	return syncDir(dir)
}

func syncDir(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}
