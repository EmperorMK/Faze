package faze

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"gitlab.com/emperormk01/faze/internal/core"
	"gitlab.com/emperormk01/faze/internal/encrypt"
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
	Levels     [][]string `json:"levels"`  // levels[0] = L0 (overlapping), levels[n] = Ln
	MaxSeq     uint64     `json:"max_seq"` // highest seq flushed or replayed
	// VlogLive tracks referenced value-log bytes per file id (decimal
	// string key). Optional: manifests written before the value log
	// lack it. Refreshed at every manifest save.
	VlogLive map[string]int64 `json:"vlog_live,omitempty"`
}

const manifestName = "MANIFEST"

// readManifest reads the catalog. cfg decrypts an encrypted manifest; a
// nil cfg on an encrypted manifest is refused (encrypt.ErrEncrypted).
func readManifest(dir string, cfg *encrypt.Config) (*manifest, error) {
	b, err := os.ReadFile(filepath.Join(dir, manifestName))
	if os.IsNotExist(err) {
		return &manifest{Version: manifestVersion, Levels: make([][]string, 1)}, nil
	}
	if err != nil {
		return nil, err
	}
	if encrypt.IsEncrypted(b) {
		if cfg == nil {
			return nil, fmt.Errorf("%s: %w", manifestName, encrypt.ErrEncrypted)
		}
		hl, err := encrypt.HeaderLen(b)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", manifestName, err)
		}
		fc, err := cfg.OpenFile(b[:hl], encrypt.ScopeManifest)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", manifestName, err)
		}
		b, err = fc.Open(b[hl:], nil)
		if err != nil {
			return nil, fmt.Errorf("%s: %w", manifestName, err)
		}
	}
	var m manifest
	if err := json.Unmarshal(b, &m); err != nil {
		if _, corrupt := err.(*json.SyntaxError); corrupt {
			return nil, fmt.Errorf("%s: %w", manifestName, core.ErrCorrupt)
		}
		return nil, err
	}
	if m.Version > manifestVersion {
		return nil, fmt.Errorf("faze: manifest format version %d is newer than this build (%d): %w", m.Version, manifestVersion, ErrFormat)
	}
	if m.Version != manifestVersion {
		return nil, fmt.Errorf("faze: manifest version %d invalid", m.Version)
	}
	for len(m.Levels) == 0 {
		m.Levels = [][]string{{}}
	}
	return &m, nil
}

// writeManifest atomically replaces the manifest (tmp file + rename).
// With cfg set the manifest is sealed under a fresh per-write data key
// (envelope, encrypt.ScopeManifest) before it lands.
func writeManifest(dir string, m *manifest, cfg *encrypt.Config) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	if cfg != nil {
		fc, hdr, err := cfg.NewFile(encrypt.ScopeManifest)
		if err != nil {
			return err
		}
		blob := fc.Seal(b, nil)
		b = append(append([]byte{}, hdr...), blob...)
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
