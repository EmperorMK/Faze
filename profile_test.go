package faze

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestApplyProfileEach(t *testing.T) {
	const mib = 1 << 20
	cases := []struct {
		p    Profile
		want Options
	}{
		{ProfileBalanced, Options{MemTableSize: 4 * mib, BlockSize: 4096, L0Trigger: 4, LevelRatio: 4, MaxLevel: 5, SSTMaxSize: 16 * mib}},
		{ProfileHotReads, Options{MemTableSize: 16 * mib, BlockSize: 2048, L0Trigger: 3, LevelRatio: 4, MaxLevel: 5, SSTMaxSize: 32 * mib}},
		{ProfileBulkIngest, Options{MemTableSize: 32 * mib, BlockSize: 8192, L0Trigger: 8, LevelRatio: 6, MaxLevel: 5, SSTMaxSize: 64 * mib, GroupCommitDelay: 2 * time.Millisecond}},
		{ProfileLowMemory, Options{MemTableSize: 1 * mib, BlockSize: 2048, L0Trigger: 3, LevelRatio: 4, MaxLevel: 5, SSTMaxSize: 4 * mib}},
	}
	for _, c := range cases {
		var got Options
		if err := got.ApplyProfile(c.p); err != nil {
			t.Fatalf("%s: %v", c.p, err)
		}
		if got.MemTableSize != c.want.MemTableSize || got.BlockSize != c.want.BlockSize ||
			got.L0Trigger != c.want.L0Trigger || got.LevelRatio != c.want.LevelRatio ||
			got.MaxLevel != c.want.MaxLevel || got.SSTMaxSize != c.want.SSTMaxSize ||
			got.GroupCommitDelay != c.want.GroupCommitDelay {
			t.Fatalf("%s: got %+v, want %+v", c.p, got, c.want)
		}
	}
}

func TestApplyProfileUnknown(t *testing.T) {
	var o Options
	err := o.ApplyProfile(Profile("turbo"))
	if err == nil || !strings.Contains(err.Error(), "turbo") {
		t.Fatalf("want unknown-profile error naming it, got %v", err)
	}
	for _, name := range ValidProfiles() {
		var o Options
		if err := o.ApplyProfile(Profile(name)); err != nil {
			t.Fatalf("ValidProfiles lists %q but ApplyProfile rejects it: %v", name, err)
		}
	}
}

func TestProfileDurabilityUntouched(t *testing.T) {
	o := Options{NoSync: true, WALBufferKB: 64}
	if err := o.ApplyProfile(ProfileBulkIngest); err != nil {
		t.Fatal(err)
	}
	if !o.NoSync || o.WALBufferKB != 64 {
		t.Fatalf("profile overwrote durability knobs: %+v", o)
	}
}

func TestProfileOverrideAfter(t *testing.T) {
	var o Options
	if err := o.ApplyProfile(ProfileHotReads); err != nil {
		t.Fatal(err)
	}
	o.MemTableSize = 8 << 20
	if o.MemTableSize != 8<<20 || o.BlockSize != 2048 {
		t.Fatalf("override after apply did not stick: %+v", o)
	}
}

func TestProfilesOpenAndWork(t *testing.T) {
	for _, name := range ValidProfiles() {
		dir := t.TempDir()
		opts := Options{Dir: dir}
		if err := opts.ApplyProfile(Profile(name)); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		d, err := Open(opts)
		if err != nil {
			t.Fatalf("%s: open: %v", name, err)
		}
		for i := 0; i < 2000; i++ {
			if err := d.Put([]byte(fmt.Sprintf("k%05d", i)), []byte(fmt.Sprintf("v%d", i))); err != nil {
				t.Fatalf("%s: put: %v", name, err)
			}
		}
		v, err := d.Get([]byte("k01000"))
		if err != nil || string(v) != "v1000" {
			t.Fatalf("%s: get: %v %q", name, err, v)
		}
		if err := d.Close(); err != nil {
			t.Fatalf("%s: close: %v", name, err)
		}
		d, err = Open(Options{Dir: dir})
		if err != nil {
			t.Fatalf("%s: reopen: %v", name, err)
		}
		if _, err := d.Get([]byte("k01000")); err != nil {
			t.Fatalf("%s: reopen get: %v", name, err)
		}
		d.Close()
	}
}
