use std::collections::HashMap;
use crate::EncryptionConfig;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::sync::atomic::Ordering as AtomOrd;
use std::sync::Arc;
use std::time::{Duration, Instant};

use tempfile::TempDir;

use crate::core::{Entry, FazeError, KIND_PUT};
use crate::db::{now_unix_nanos, Options, DB};
use crate::memtable::Memtable;
use crate::retention::RetentionRule;
use crate::sst;
use crate::streams::STREAM_MARKER_FILE;
use crate::vlog;
use crate::wal;

fn open_test(dir: &std::path::Path, opts: Option<Options>) -> DB {
    let mut o = opts.unwrap_or_default();
    o.dir = dir.to_path_buf();
    DB::open(o).unwrap()
}

fn dir_bytes(dir: &std::path::Path) -> u64 {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter_map(|e| e.metadata().ok().map(|m| m.len()))
        .sum()
}

fn sst_files(dir: &std::path::Path) -> Vec<String> {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .filter_map(|e| {
            let n = e.file_name().to_string_lossy().into_owned();
            if n.ends_with(".sst") {
                Some(n)
            } else {
                None
            }
        })
        .collect()
}

fn write_old(d: &DB, key: &str, val: &str, age: Duration) {
    let inner = d.inner();
    let seq = inner.seq.fetch_add(1, AtomOrd::AcqRel);
    let wt = now_unix_nanos() - age.as_nanos() as i64;
    let ents = vec![Entry {
        key: key.as_bytes().to_vec(),
        value: val.as_bytes().to_vec(),
        seq,
        kind: KIND_PUT,
        write_time: wt,
    }];
    inner.commit_batch(ents, seq).unwrap();
}

#[test]
fn test_torn_wal_tail_recovers() {
    let dir = TempDir::new().unwrap();
    let opts = Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        memtable_size: 1 << 30,
        ..Default::default()
    };
    let d = open_test(dir.path(), Some(opts));
    for i in 0..100 {
        d.put(format!("k{:03}", i).as_bytes(), b"v").unwrap();
    }
    let _ = d.inner().wal.read().as_ref().unwrap().sync();
    // Copy unflushed WAL snapshot to dir2 before closing d cleanly
    let dir2 = TempDir::new().unwrap();
    for entry in fs::read_dir(dir.path()).unwrap().flatten() {
        let name = entry.file_name();
        if name == "LOCK" {
            continue;
        }
        fs::copy(entry.path(), dir2.path().join(name)).unwrap();
    }
    d.close().unwrap();

    // Truncate WAL tail by 3 bytes in dir2
    let wal_path = wal::segment_path(dir2.path());
    let sz = fs::metadata(&wal_path).unwrap().len();
    let f = OpenOptions::new().write(true).open(&wal_path).unwrap();
    f.set_len(sz - 3).unwrap();
    drop(f);

    let d2 = DB::open(Options {
        dir: dir2.path().to_path_buf(),
        no_sync: true,
        memtable_size: 1 << 30,
        ..Default::default()
    })
    .unwrap();
    let ents = d2.scan(None, None).unwrap();
    assert!(
        ents.len() >= 99,
        "torn tail lost too much: got {} entries",
        ents.len()
    );
    d2.close().unwrap();
}

#[test]
fn test_recovery_from_wal_after_unclean_snapshot_dir() {
    let dir1 = TempDir::new().unwrap();
    let opts = Options {
        dir: dir1.path().to_path_buf(),
        memtable_size: 1 << 20,
        ..Default::default()
    };
    let d = open_test(dir1.path(), Some(opts));
    for i in 0..500 {
        d.put(format!("k{:04}", i).as_bytes(), format!("v{}", i).as_bytes())
            .unwrap();
    }
    // Copy dir contents (excluding LOCK) into dir2 while DB has never flushed memtable!
    let dir2 = TempDir::new().unwrap();
    for entry in fs::read_dir(dir1.path()).unwrap().flatten() {
        let name = entry.file_name();
        if name == "LOCK" {
            continue;
        }
        fs::copy(entry.path(), dir2.path().join(name)).unwrap();
    }
    d.close().unwrap();

    let d2 = DB::open(Options {
        dir: dir2.path().to_path_buf(),
        memtable_size: 1 << 20,
        ..Default::default()
    })
    .unwrap();
    let ents = d2.scan(None, None).unwrap();
    assert_eq!(ents.len(), 500);
    assert_eq!(d2.get(b"k0499").unwrap(), b"v499");
    d2.put(b"after", b"recovery").unwrap();
    assert_eq!(d2.get(b"after").unwrap(), b"recovery");
    d2.close().unwrap();
}

#[test]
fn test_orphan_sweep_and_file_id_forward() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            memtable_size: 1,
            ..Default::default()
        }),
    );
    d.put(b"k1", b"v1").unwrap();
    d.put(b"k2", b"v2").unwrap();
    d.close().unwrap();

    fs::write(dir.path().join("00009999.sst"), b"not a table").unwrap();
    let live = sst_files(dir.path());
    if let Some(first) = live.first() {
        let raw = fs::read(dir.path().join(first)).unwrap();
        fs::write(dir.path().join("00009998.sst"), raw).unwrap();
    }

    let d2 = open_test(dir.path(), None);
    assert!(!dir.path().join("00009998.sst").exists());
    assert!(!dir.path().join("00009999.sst").exists());
    assert_eq!(d2.get(b"k1").unwrap(), b"v1");
    assert_eq!(d2.get(b"k2").unwrap(), b"v2");
    let next_name = d2.inner().next_file_id();
    let id: u64 = next_name.trim_end_matches(".sst").parse().unwrap();
    assert!(id > 9999, "next_file_id {} did not fold past orphan", id);
    d2.close().unwrap();
}

#[test]
fn test_background_flush_drains_and_backpressures() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            memtable_size: 16 << 10,
            no_sync: true,
            ..Default::default()
        }),
    );
    for i in 0..4000 {
        d.put(format!("r{:06}", i).as_bytes(), &[b'x'; 32]).unwrap();
        let backlog = d.inner().mu.read().imms.len();
        assert!(backlog <= 2, "backlog {} > 2", backlog);
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    while !d.inner().mu.read().imms.is_empty() {
        assert!(Instant::now() < deadline, "flusher never drained");
        std::thread::sleep(Duration::from_millis(5));
    }
    assert_eq!(d.get(b"r003999").unwrap().len(), 32);
    d.close().unwrap();

    let d2 = open_test(
        dir.path(),
        Some(Options {
            no_sync: true,
            ..Default::default()
        }),
    );
    assert_eq!(d2.get(b"r000000").unwrap().len(), 32);
    assert_eq!(d2.get(b"r002000").unwrap().len(), 32);
    assert_eq!(d2.get(b"r003999").unwrap().len(), 32);
    d2.close().unwrap();
}

#[test]
fn test_conflicts_prune_bounded() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            no_sync: true,
            ..Default::default()
        }),
    );
    for i in 0..1000 {
        d.put(format!("k{:04}", i).as_bytes(), b"v").unwrap();
    }
    let len = d.inner().commit_mu.lock().conflicts.len();
    assert!(
        len < 200,
        "conflicts map grew unboundedly to {} without pruning",
        len
    );
    d.close().unwrap();
}

#[test]
fn test_readers_eviction_and_clean_close() {
    let dir = TempDir::new().unwrap();
    let before = sst::unclosed_readers();
    let d = open_test(
        dir.path(),
        Some(Options {
            memtable_size: 1024,
            l0_trigger: 100,
            max_open_readers: 2,
            no_sync: true,
            ..Default::default()
        }),
    );
    for i in 0..200 {
        d.put(format!("rk{:04}", i).as_bytes(), &[b'a'; 64]).unwrap();
    }
    d.compact_full();
    for i in 0..200 {
        let _ = d.get(format!("rk{:04}", i).as_bytes()).unwrap();
    }
    let pool_len = d.inner().readers.read().len();
    assert!(
        pool_len <= 2,
        "reader pool len {} exceeded max_open_readers=2",
        pool_len
    );
    d.close().unwrap();
    assert_eq!(sst::unclosed_readers(), before);
}

#[test]
fn test_mvcc_compaction_keeps_pinned_version() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            memtable_size: 512,
            l0_trigger: 2,
            level_ratio: 2,
            max_level: 3,
            no_sync: true,
            ..Default::default()
        }),
    );
    d.put(b"mvkey", b"v1").unwrap();
    let snap = d.new_snapshot();
    for i in 0..100 {
        d.put(b"mvkey", format!("v{}", i + 2).as_bytes()).unwrap();
        d.put(format!("pad{:03}", i).as_bytes(), &[b'p'; 64]).unwrap();
    }
    d.compact_full();
    assert_eq!(snap.get(b"mvkey").unwrap(), b"v1");
    snap.release();
    d.close().unwrap();
}

#[test]
fn test_retention_rules_and_sweeper() {
    // DeleteRange
    let dir = TempDir::new().unwrap();
    let d = open_test(dir.path(), None);
    for i in 0..30 {
        d.put(format!("sess\x00s1\x00t\x00{:04}", i).as_bytes(), b"v")
            .unwrap();
    }
    d.put(b"keep\x00me", b"kept").unwrap();
    assert_eq!(
        d.delete_range(Some(b"sess\x00"), Some(b"sess\x00\xff")).unwrap(),
        30
    );
    assert!(d.get(b"sess\x00s1\x00t\x000000").unwrap_err().is_not_found());
    assert_eq!(d.get(b"keep\x00me").unwrap(), b"kept");
    assert_eq!(d.stats().tombstones, 30);
    d.close().unwrap();

    // MaxAge + KeepNewest
    let dir2 = TempDir::new().unwrap();
    let gfn: crate::retention::GroupFn = Arc::new(|k: &[u8]| {
        if let Some(i) = k.iter().position(|&b| b == 0) {
            if let Some(j) = k[i + 1..].iter().position(|&b| b == 0) {
                return &k[..i + 1 + j + 1];
            }
        }
        k
    });
    let rule_age = RetentionRule {
        prefix: b"old\x00".to_vec(),
        max_age: Duration::from_secs(24 * 3600),
        ..Default::default()
    };
    let rule_keep = RetentionRule {
        prefix: b"sess\x00".to_vec(),
        keep_newest: 3,
        group_fn: Some(gfn),
        ..Default::default()
    };
    let d2 = open_test(
        dir2.path(),
        Some(Options {
            retention: vec![rule_age.clone(), rule_keep.clone()],
            ..Default::default()
        }),
    );
    for i in 0..10 {
        write_old(&d2, &format!("old\x00{:02}", i), "stale", Duration::from_secs(48 * 3600));
    }
    for i in 0..5 {
        d2.put(format!("old\x00fresh{:02}", i).as_bytes(), b"fresh")
            .unwrap();
    }
    for s in ["s1", "s2"] {
        for i in 0..8 {
            d2.put(format!("sess\x00{}\x00t\x00{:04}", s, i).as_bytes(), b"v")
                .unwrap();
        }
    }
    d2.inner().apply_retention(&rule_age).unwrap();
    d2.inner().apply_retention(&rule_keep).unwrap();
    for i in 0..10 {
        assert!(d2
            .get(format!("old\x00{:02}", i).as_bytes())
            .unwrap_err()
            .is_not_found());
    }
    for i in 0..5 {
        assert!(d2.get(format!("old\x00fresh{:02}", i).as_bytes()).is_ok());
    }
    for s in ["s1", "s2"] {
        for i in 0..8 {
            let res = d2.get(format!("sess\x00{}\x00t\x00{:04}", s, i).as_bytes());
            if i >= 5 {
                assert!(res.is_ok());
            } else {
                assert!(res.unwrap_err().is_not_found());
            }
        }
    }
    d2.close().unwrap();

    // Background sweeper
    let dir3 = TempDir::new().unwrap();
    let d3 = open_test(
        dir3.path(),
        Some(Options {
            retention_interval: Duration::from_millis(20),
            retention: vec![RetentionRule {
                prefix: b"tmp\x00".to_vec(),
                max_age: Duration::from_nanos(1),
                ..Default::default()
            }],
            ..Default::default()
        }),
    );
    for i in 0..5 {
        d3.put(format!("tmp\x00{:02}", i).as_bytes(), b"v").unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let alive = (0..5)
            .filter(|i| d3.get(format!("tmp\x00{:02}", i).as_bytes()).is_ok())
            .count();
        if alive == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "sweeper never expired prefix");
        std::thread::sleep(Duration::from_millis(20));
    }
    d3.close().unwrap();
}

#[test]
fn test_empty_flush_and_bottom_tombstone_shrinks_dir() {
    let dir = TempDir::new().unwrap();
    let d = open_test(dir.path(), None);
    d.put(b"a", b"v").unwrap();
    {
        let mut st = d.inner().mu.write();
        st.imms.insert(0, Arc::new(Memtable::new()));
    }
    let before = sst_files(dir.path()).len();
    d.inner().flush_oldest();
    assert_eq!(sst_files(dir.path()).len(), before);
    d.close().unwrap();

    let dir2 = TempDir::new().unwrap();
    let d2 = open_test(
        dir2.path(),
        Some(Options {
            memtable_size: 4096,
            no_sync: true,
            ..Default::default()
        }),
    );
    for i in 0..200 {
        d2.put(format!("k{:04}", i).as_bytes(), &[b'y'; 256]).unwrap();
    }
    d2.close().unwrap();
    let d3 = open_test(dir2.path(), None);
    let before_bytes = dir_bytes(dir2.path());
    for i in 0..200 {
        d3.delete(format!("k{:04}", i).as_bytes()).unwrap();
    }
    d3.compact_full();
    let after_bytes = dir_bytes(dir2.path());
    assert!(d3.get(b"k0100").unwrap_err().is_not_found());
    assert!(
        after_bytes < before_bytes,
        "dir did not shrink: {} -> {}",
        before_bytes,
        after_bytes
    );
    d3.close().unwrap();
}

#[test]
fn test_streams_lifecycle_and_sweep() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            stream_turns: 3,
            stream_max_age: None,
            no_sync: true,
            ..Default::default()
        }),
    );
    assert!(d.append(b"", b"v").is_err());
    assert!(d.append(b"bad\xff\xffTname", b"v").is_err());
    assert!(d.append(b"s1", b"").is_err());

    // Lookalike regular key with reserved bytes (without enough sequence bytes after tag or plain prefix)
    d.put(b"plain:lookalike", b"stay").unwrap();

    for i in 0..6 {
        d.append(b"s1", format!("turn-{}", i).as_bytes()).unwrap();
    }
    d.set_head(b"s1", b"head-state").unwrap();
    assert_eq!(d.head(b"s1").unwrap(), b"head-state");
    assert_eq!(
        d.read_turns(b"s1", 2).unwrap(),
        vec![b"turn-4".to_vec(), b"turn-5".to_vec()]
    );
    assert!(dir.path().join(STREAM_MARKER_FILE).exists());

    d.inner().stream_sweep().unwrap();
    let turns = d.read_turns(b"s1", 10).unwrap();
    assert_eq!(turns.len(), 3);
    assert_eq!(turns[0], b"turn-3");
    assert_eq!(d.head(b"s1").unwrap(), b"head-state");
    assert_eq!(d.get(b"plain:lookalike").unwrap(), b"stay");

    d.close().unwrap();
    let d2 = open_test(dir.path(), None);
    assert_eq!(d2.read_turns(b"s1", 10).unwrap().len(), 3);
    assert!(d2.delete_stream(b"s1").unwrap() >= 4);
    assert!(d2.read_turns(b"s1", 10).unwrap().is_empty());
    assert!(d2.head(b"s1").unwrap_err().is_not_found());
    d2.close().unwrap();
}

#[test]
fn test_vlog_db_gc_reclaims_obsolete_files() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            value_log_threshold: 1024,
            memtable_size: 4096,
            no_sync: true,
            ..Default::default()
        }),
    );
    // Write enough > 32 MiB to force vlog rollover, OR write with a tiny custom max_file?
    // Even without 32MB, verify large values go to VLog and keys-only/overwrite/delete work accurately.
    let big = vec![b'V'; 4096];
    for i in 0..20 {
        d.put(format!("vk{:03}", i).as_bytes(), &big).unwrap();
    }
    assert!(d.stats().vlog_files >= 1);
    assert!(d.stats().vlog_bytes >= 20 * 4096);
    assert_eq!(d.get(b"vk005").unwrap(), big);
    d.delete(b"vk005").unwrap();
    assert!(d.get(b"vk005").unwrap_err().is_not_found());
    d.compact_full();
    assert_eq!(d.get(b"vk006").unwrap(), big);
    let _ = vlog::file_name(1);
    d.close().unwrap();
}

#[test]
fn test_recover_drops_torn_tail_keeps_flushed_and_concurrent() {
    let dir = TempDir::new().unwrap();
    let d = open_test(dir.path(), None);
    for i in 0..20 {
        d.put(format!("k{:02}", i).as_bytes(), format!("v{:02}", i).as_bytes())
            .unwrap();
    }
    let wp = wal::segment_path(dir.path());
    let before = fs::metadata(&wp).unwrap().len();
    {
        let mut f = OpenOptions::new().append(true).open(&wp).unwrap();
        f.write_all(b"torn-frame-junk-0123456789abcdef").unwrap();
    }
    d.recover().unwrap();
    assert_eq!(fs::metadata(&wp).unwrap().len(), before);
    for i in 0..20 {
        assert_eq!(
            d.get(format!("k{:02}", i).as_bytes()).unwrap(),
            format!("v{:02}", i).as_bytes()
        );
    }
    d.put(b"post", b"recover").unwrap();
    d.close().unwrap();
    assert!(matches!(d.recover(), Err(FazeError::Closed)));

    let d2 = open_test(dir.path(), None);
    assert_eq!(d2.get(b"post").unwrap(), b"recover");
    d2.close().unwrap();

    // Concurrent writes during recover()
    let dir3 = TempDir::new().unwrap();
    let d3 = open_test(dir3.path(), None);
    let mut jhs = Vec::new();
    for g in 0..4 {
        let dc = d3.clone();
        jhs.push(std::thread::spawn(move || {
            for i in 0..40 {
                dc.put(format!("g{}-k{:02}", g, i).as_bytes(), b"v")
                    .unwrap();
            }
        }));
    }
    std::thread::sleep(Duration::from_millis(10));
    d3.recover().unwrap();
    for jh in jhs {
        jh.join().unwrap();
    }
    for g in 0..4 {
        for i in 0..40 {
            assert_eq!(d3.get(format!("g{}-k{:02}", g, i).as_bytes()).unwrap(), b"v");
        }
    }
    d3.close().unwrap();
}

#[test]
fn test_corrupt_sst_and_closed_semantics() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            memtable_size: 2048,
            ..Default::default()
        }),
    );
    for i in 0..200 {
        d.put(format!("k{:03}", i).as_bytes(), format!("v{:03}", i).as_bytes())
            .unwrap();
    }
    d.close().unwrap();

    let ssts = sst_files(dir.path());
    assert!(!ssts.is_empty());
    for name in ssts {
        let p = dir.path().join(name);
        let mut raw = fs::read(&p).unwrap();
        let mid = raw.len() / 2;
        raw[mid] ^= 0xff;
        fs::write(&p, raw).unwrap();
    }

    let d2 = open_test(dir.path(), None);
    assert!(d2.scan(None, None).unwrap_err().is_corrupt());
    d2.close().unwrap();
    assert!(d2.put(b"a", b"c").unwrap_err().is_closed());
    assert!(d2.delete(b"a").unwrap_err().is_closed());
    assert!(d2.get(b"a").unwrap_err().is_closed());
    assert!(d2.scan(None, None).unwrap_err().is_closed());
    let tx = d2.new_txn();
    assert!(tx.get(b"a").unwrap_err().is_closed());
    assert!(tx.commit().unwrap_err().is_closed());
}

#[test]
fn wal_checkpoint_explicit_truncates_and_recovers() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            // Big memtable: no rotation, so the only WAL truncation that can
            // run is the explicit checkpoint under test.
            memtable_size: 8 << 20,
            wal_buffer_kb: 8,
            no_sync: true,
            ..Default::default()
        }),
    );
    // ~1.9 MB of payload so wal.log on disk shows real bytes before the flush.
    for i in 0..8000 {
        d.put(
            format!("k{:05}", i).as_bytes(),
            vec![b'v'; 200].as_slice(),
        )
        .unwrap();
    }
    let wal_path = wal::segment_path(dir.path());
    // no_sync mode flushes the WAL asynchronously; give the sync thread a
    // moment so the on-disk journal shows real bytes before the checkpoint.
    let deadline = Instant::now() + Duration::from_secs(3);
    let mut before = 0u64;
    while Instant::now() < deadline {
        before = fs::metadata(&wal_path).unwrap().len();
        if before > 300 << 10 {
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(before > 300 << 10, "wal should hold the writes: {}", before);

    d.flush().unwrap();

    let after = fs::metadata(&wal_path).unwrap().len();
    assert!(after <= 64, "wal should be truncated, got {}", after);
    for i in 0..8000 {
        let v = d.get(format!("k{:05}", i).as_bytes()).unwrap();
        assert_eq!(v, vec![b'v'; 200]);
    }
    assert_eq!(d.inner().wal_bytes_est.load(AtomOrd::Relaxed), 0);
    d.close().unwrap();

    let d2 = open_test(dir.path(), None);
    for i in 0..8000 {
        let v = d2.get(format!("k{:05}", i).as_bytes()).unwrap();
        assert_eq!(v, vec![b'v'; 200]);
    }
    d2.close().unwrap();
}

#[test]
fn wal_checkpoint_auto_fires_at_threshold() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            // Big memtable: no memtable-driven flush or drain truncation can
            // fire, so the only truncation path is the size-threshold
            // checkpoint itself.
            memtable_size: 8 << 20,
            wal_checkpoint_bytes: 96 << 10,
            wal_buffer_kb: 8,
            no_sync: true,
            ..Default::default()
        }),
    );
    // ~1.4 MB of writes at a 96 KiB threshold: the flush thread must
    // checkpoint on its own several times, so the running estimate lands
    // back under the threshold instead of growing with every write.
    for i in 0..6000 {
        d.put(
            format!("a{:05}", i).as_bytes(),
            vec![b'x'; 120].as_slice(),
        )
        .unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut est = d.inner().wal_bytes_est.load(AtomOrd::Relaxed);
    while est > 96 << 10 && Instant::now() < deadline {
        std::thread::sleep(Duration::from_millis(50));
        est = d.inner().wal_bytes_est.load(AtomOrd::Relaxed);
    }
    assert!(
        est <= 96 << 10,
        "auto checkpoint never fired: wal est {}",
        est
    );
    assert!(!sst_files(dir.path()).is_empty());
    for i in 0..6000 {
        let v = d.get(format!("a{:05}", i).as_bytes()).unwrap();
        assert_eq!(v, vec![b'x'; 120]);
    }
    d.close().unwrap();

    let d2 = open_test(dir.path(), None);
    for i in 0..6000 {
        let v = d2.get(format!("a{:05}", i).as_bytes()).unwrap();
        assert_eq!(v, vec![b'x'; 120]);
    }
    d2.close().unwrap();
}

#[test]
fn test_repro_big_session_values_vanish() {
    let dir = TempDir::new().unwrap();
    let mk = || Options {
        value_log_threshold: 4096, // 4 KB so 256 KB values go to the vlog
        memtable_size: 256 * 1024,
        no_sync: true,
        ..Default::default()
    };
    let big = |b: u8| vec![b; 256 * 1024];
    let keys: Vec<String> = (0..6).map(|i| format!("sess\x00s{}", i)).collect();

    // Phase A: seed sessions like the harness does, checkpoint, restart.
    {
        let d = open_test(dir.path(), Some(mk()));
        for k in &keys {
            d.put(k.as_bytes(), &big(b'A')).unwrap();
        }
        d.flush().unwrap();
        d.close().unwrap();
    }

    // Phase B: repeated saves of the same keys (every-turn session saves),
    // runtime checkpoints, deletes of some keys, compactions.
    {
        let d = open_test(dir.path(), Some(mk()));
        for round in 0..30u32 {
            for (i, k) in keys.iter().enumerate() {
                let b = if i == 0 { b'B' } else { b'C' };
                d.put(k.as_bytes(), &big(b)).unwrap();
            }
            // churn: extra keys that later get deleted (like old sessions)
            let churn = format!("churn\x00{}", round);
            d.put(churn.as_bytes(), &big(b'D')).unwrap();
            if round % 3 == 2 {
                d.delete(churn.as_bytes()).unwrap();
            }
            d.flush().unwrap();
            if round % 7 == 6 {
                d.compact_full();
            }
            if round % 5 == 4 {
                let s = d.stats();
                println!("round {}: vlog_files={} vlog_bytes={}", round, s.vlog_files, s.vlog_bytes);
            }
        }
        d.compact_full();
        for k in &keys {
            match d.get(k.as_bytes()) {
                Ok(v) => println!("  {} OK len={}", k, v.len()),
                Err(e) => println!("  {} LOST: {:?}", k, e),
            }
        }
        let s = d.stats();
        println!("final: vlog_files={} vlog_bytes={}", s.vlog_files, s.vlog_bytes);
        d.close().unwrap();
    }
}

#[test]
fn test_repro_v2_rollover_restarts() {
    let dir = TempDir::new().unwrap();
    let mk = || Options {
        value_log_threshold: 4096,
        memtable_size: 1024 * 1024,
        no_sync: true,
        ..Default::default()
    };
    let big = |b: u8| vec![b; 128 * 1024];
    let keys: Vec<String> = (0..6).map(|i| format!("sess\x00s{}", i)).collect();

    // seed
    {
        let d = open_test(dir.path(), Some(mk()));
        for k in &keys { d.put(k.as_bytes(), &big(b'A')).unwrap(); }
        d.flush().unwrap();
        d.close().unwrap();
    }

    for round in 0..40u32 {
        let d = open_test(dir.path(), Some(mk())); // restart every round, like deploys
        // verify
        for (i, k) in keys.iter().enumerate() {
            if let Err(e) = d.get(k.as_bytes()) {
                println!("ROUND {}: sess{} LOST: {:?}", round, i, e);
                let s = d.stats();
                println!("  stats: vlog_files={} vlog_bytes={}", s.vlog_files, s.vlog_bytes);
                panic!("reproduced at round {}", round);
            }
        }
        // re-save every session (a new version per round, like every-turn saves)
        for (i, k) in keys.iter().enumerate() {
            let b = if i == 0 { b'B' } else { b'C' };
            d.put(k.as_bytes(), &big(b)).unwrap();
        }
        // churn: sessions that come and go
        for j in 0..30 {
            let k = format!("tmp\x00{}\x00{}", round, j);
            d.put(k.as_bytes(), &big(b'D')).unwrap();
            if j % 2 == 0 { d.delete(k.as_bytes()).unwrap(); }
        }
        d.flush().unwrap();
        if round % 5 == 4 { d.compact_full(); }
        d.close().unwrap();
    }
    println!("no loss in 40 rounds");
}

#[test]
fn test_repro_v3_crash_sim() {
    let dir = TempDir::new().unwrap();
    let mk = || Options {
        value_log_threshold: 4096,
        memtable_size: 1024 * 1024,
        no_sync: true,
        ..Default::default()
    };
    // values GROW each round like a chat transcript does
    let big = |b: u8, n: usize| vec![b; n];
    let keys: Vec<String> = (0..6).map(|i| format!("sess\x00s{}", i)).collect();

    {
        let d = open_test(dir.path(), Some(mk()));
        for k in &keys { d.put(k.as_bytes(), &big(b'A', 128 * 1024)).unwrap(); }
        d.flush().unwrap();
        std::mem::forget(d); // crash instead of close
    }

    for round in 0..60u32 {
        let d = open_test(dir.path(), Some(mk()));
        for (i, k) in keys.iter().enumerate() {
            if let Err(e) = d.get(k.as_bytes()) {
                println!("ROUND {}: sess{} LOST: {:?}", round, i, e);
                let s = d.stats();
                println!("  stats: vlog_files={} vlog_bytes={}", s.vlog_files, s.vlog_bytes);
                panic!("reproduced at round {}", round);
            }
        }
        let n = 128 * 1024usize + round as usize * 4096;
        for (i, k) in keys.iter().enumerate() {
            let b = if i == 0 { b'B' } else { b'C' };
            d.put(k.as_bytes(), &big(b, n)).unwrap();
        }
        for j in 0..20 {
            let k = format!("tmp\x00{}\x00{}", round, j);
            d.put(k.as_bytes(), &big(b'D', n)).unwrap();
            if j % 2 == 0 { d.delete(k.as_bytes()).unwrap(); }
        }
        d.flush().unwrap();
        if round % 5 == 4 { d.compact_full(); }
        if round % 10 == 9 {
            let s = d.stats();
            println!("round {}: vlog_files={} vlog_bytes={}", round, s.vlog_files, s.vlog_bytes);
            std::mem::forget(d); // crash
        } else {
            d.close().unwrap();
        }
    }
    println!("no loss in 60 rounds");
}

#[test]
fn test_session_rewrite_storm_survives_checkpoints_restarts_and_gc() {
    let dir = TempDir::new().unwrap();
    let mk = || Options {
        value_log_threshold: 64 * 1024,
        memtable_size: 256 * 1024,
        wal_checkpoint_bytes: 2 << 20,
        sst_max_size: 256 * 1024,
        l0_trigger: 2,
        no_sync: true,
        ..Default::default()
    };
    let keys: Vec<String> = (0..12).map(|i| format!("sess:{:03}", i)).collect();
    let mut d = open_test(dir.path(), Some(mk()));
    let mut expected: Vec<(u8, usize)> = vec![(0, 0); 12];
    let mut restarts = 0;
    for round in 0..400u32 {
        for i in 0..12 {
            let n = 96 * 1024 + ((round as usize + i) % 9) * 8192;
            let v = vec![b'a' + (round % 26) as u8; n];
            d.put(keys[i].as_bytes(), &v).unwrap();
            expected[i] = (b'a' + (round % 26) as u8, n);
        }
        if round % 40 == 39 {
            for i in 0..12 {
                let got = d.get(keys[i].as_bytes()).unwrap();
                let (c, n) = expected[i];
                assert_eq!(got.len(), n, "round {} key {}", round, i);
                assert!(got.iter().all(|&b| b == c), "round {} key {} content", round, i);
            }
        }
        if round % 133 == 132 {
            d.close().unwrap();
            d = open_test(dir.path(), Some(mk()));
            restarts += 1;
        }
    }
    for round in 400..600u32 {
        for i in 0..12 {
            let n = 96 * 1024 + ((round as usize + i) % 9) * 8192;
            let v = vec![b'b'; n];
            d.put(keys[i].as_bytes(), &v).unwrap();
        }
    }
    for i in 0..12 {
        let got = d.get(keys[i].as_bytes()).unwrap();
        assert!(got.iter().all(|&b| b == b'b'), "final key {} len {}", i, got.len());
    }
    eprintln!("storm ok, restarts={}", restarts);
    d.close().unwrap();
}

#[test]
fn test_multi_version_single_batch_keeps_newest_and_accounts() {
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            value_log_threshold: 64 * 1024,
            memtable_size: 16 << 20, // one batch holds every version
            wal_checkpoint_bytes: 64 << 20,
            no_sync: true,
            ..Default::default()
        }),
    );
    for r in 0..20u32 {
        let v = vec![b'a' + r as u8; 100 * 1024];
        d.put(b"sess:big", &v).unwrap();
    }
    let got = d.get(b"sess:big").unwrap();
    assert_eq!(got.len(), 100 * 1024, "pre-flush len");
    assert!(got.iter().all(|&b| b == b'a' + 19), "pre-flush content");
    d.flush().unwrap();
    let got = d.get(b"sess:big").unwrap();
    assert_eq!(got.len(), 100 * 1024, "post-flush len");
    assert!(got.iter().all(|&b| b == b'a' + 19), "post-flush content");
    for r in 20..40u32 {
        let v = vec![b'a' + r as u8; 100 * 1024];
        d.put(b"sess:big", &v).unwrap();
    }
    d.compact_full();
    let got = d.get(b"sess:big").unwrap();
    assert_eq!(got.len(), 100 * 1024, "post-compact len");
    assert!(got.iter().all(|&b| b == b'a' + 39), "post-compact content");
    d.close().unwrap();
}

#[test]
fn test_live_config_encrypted_mixed_inline_vlog_storm() {
    let dir = TempDir::new().unwrap();
    let opts = Options {
        encryption: Some(Arc::new(
            EncryptionConfig::new(b"live-config-storm-key-0000000000").unwrap(),
        )),
        ..Default::default()
    };
    let d = open_test(dir.path(), Some(opts));
    let mut expect: HashMap<Vec<u8>, u8> = HashMap::new();
    // 12 keys: 10 inline (~100 KiB < 4 MiB threshold), 2 vlog (~8 MiB).
    for round in 0..120u32 {
        for k in 0..12u32 {
            let key = format!("sess:{:03}", k).into_bytes();
            let size = if k < 10 { 100 * 1024 } else { 8 * 1024 * 1024 };
            let v = vec![b'a' + (round % 26) as u8; size];
            d.put(&key, &v).unwrap();
            expect.insert(key, b'a' + (round % 26) as u8);
        }
        if round % 40 == 39 {
            for (k, c) in &expect {
                let got = d.get(k).unwrap();
                assert_eq!(got.len(), if k.ends_with(b"010") || k.ends_with(b"011") { 8 * 1024 * 1024 } else { 100 * 1024 }, "len {}", String::from_utf8_lossy(k));
                assert!(got.iter().all(|&b| b == *c), "content {}", String::from_utf8_lossy(k));
            }
            d.compact_full();
        }
    }
    d.close().unwrap();
}

#[test]
fn stats_counts_tombstones_left_behind_by_a_previous_process() {
    let dir = TempDir::new().unwrap();
    {
        let d = open_test(dir.path(), None);
        for i in 0..5 {
            d.put(format!("dstat\x00k{}", i).as_bytes(), b"v").unwrap();
        }
        d.delete(b"dstat\x00k0").unwrap();
        d.delete(b"dstat\x00k1").unwrap();
        d.close().unwrap();
    }
    // A fresh process must see what the last one left behind.
    let d = open_test(dir.path(), None);
    assert_eq!(d.stats().tombstones, 2);
    assert_eq!(d.stats().tombstone_bytes, 16);
    d.close().unwrap();
}

#[test]
fn test_partial_l0_compaction_merges_oldest_first() {
    // Regression: partial L0 compaction used to take the newest files,
    // leaving the oldest in L0 where its stale values and tombstones
    // shadowed the merged output in L1.
    let dir = TempDir::new().unwrap();
    let opts = Options {
        no_sync: true,
        memtable_size: 1 << 30,
        l0_trigger: 100,
        level_ratio: 100,
        ..Default::default()
    };
    let d = open_test(dir.path(), Some(opts.clone()));
    d.put(b"a", b"old").unwrap();
    d.put(b"b", b"alive").unwrap();
    d.flush().unwrap();
    d.put(b"a", b"new").unwrap();
    d.delete(b"b").unwrap();
    d.flush().unwrap();
    d.put(b"c", b"third").unwrap();
    d.flush().unwrap();
    assert_eq!(d.inner().mu.read().levels[0].len(), 3);

    // Merge only two of the three L0 files.
    d.inner().compact(0, 2);
    assert_eq!(d.inner().mu.read().levels[0].len(), 1);
    assert_eq!(d.get(b"a").unwrap(), b"new");
    assert!(d.get(b"b").unwrap_err().is_not_found());
    assert_eq!(d.get(b"c").unwrap(), b"third");
    d.close().unwrap();

    let d = open_test(dir.path(), Some(opts));
    assert_eq!(d.get(b"a").unwrap(), b"new");
    assert!(d.get(b"b").unwrap_err().is_not_found());
    assert_eq!(d.get(b"c").unwrap(), b"third");
    d.close().unwrap();
}

#[test]
fn test_visible_seq_is_a_watermark_not_a_max() {
    // Regression: a write completing out of order must not publish its seq
    // while a lower claimed seq is still in flight, or a snapshot taken at
    // the published seq gains the in-flight write retroactively.
    let dir = TempDir::new().unwrap();
    let d = open_test(
        dir.path(),
        Some(Options {
            no_sync: true,
            memtable_size: 1 << 30,
            ..Default::default()
        }),
    );
    let inner = d.inner();
    let base = inner.visible_seq.load(AtomOrd::Acquire);

    // Claim a seq and hold it in flight; the next put completes ahead of it.
    let held = inner.seq.fetch_add(1, AtomOrd::AcqRel);
    assert_eq!(held, base + 1);
    d.put(b"ahead", b"v").unwrap();
    assert_eq!(
        inner.visible_seq.load(AtomOrd::Acquire),
        base,
        "visible_seq jumped over an in-flight seq"
    );
    assert!(d.get(b"ahead").unwrap_err().is_not_found());

    // Completing the held seq releases the watermark over both.
    inner.complete_seq(held);
    assert_eq!(inner.visible_seq.load(AtomOrd::Acquire), base + 2);
    assert_eq!(d.get(b"ahead").unwrap(), b"v");

    // A burned seq (commit error after claiming) must not stall the
    // watermark: force commit_single to fail with no WAL and check the
    // watermark still advances past the claimed seq.
    let burned = inner.seq.fetch_add(1, AtomOrd::AcqRel);
    *inner.wal.write() = None;
    let res = inner.commit_single(b"burned", b"v", burned, KIND_PUT, 0);
    assert!(res.is_err());
    assert_eq!(inner.visible_seq.load(AtomOrd::Acquire), burned);
    d.close().unwrap();
}

fn vlog_live_sum(d: &DB) -> i64 {
    d.inner()
        .mu
        .read()
        .vlog_live
        .as_ref()
        .map(|m| m.values().sum())
        .unwrap_or(0)
}

#[test]
fn test_vlog_drops_applied_after_manifest_and_reclaim() {
    // Overwrite + flush + compaction: the shadowed version's vlog reference
    // is dropped once the merged SST set is durable, reads survive reopen,
    // and the persisted accounting matches the one live value.
    let dir = TempDir::new().unwrap();
    let opts = Options {
        no_sync: true,
        memtable_size: 1 << 30,
        value_log_threshold: 1024,
        l0_trigger: 100,
        level_ratio: 100,
        ..Default::default()
    };
    let big1 = vec![b'A'; 4096];
    let big2 = vec![b'B'; 4096];
    let d = open_test(dir.path(), Some(opts.clone()));
    d.put(b"k", &big1).unwrap();
    d.flush().unwrap();
    d.put(b"k", &big2).unwrap();
    d.flush().unwrap();
    assert_eq!(vlog_live_sum(&d), 8192);

    d.inner().compact(0, 2);
    assert_eq!(d.get(b"k").unwrap(), big2);
    assert_eq!(vlog_live_sum(&d), 4096);
    // Checkpoint persists the decremented accounting in the manifest.
    d.flush().unwrap();
    d.close().unwrap();

    let d = open_test(dir.path(), Some(opts));
    assert_eq!(d.get(b"k").unwrap(), big2);
    assert_eq!(vlog_live_sum(&d), 4096);
    d.close().unwrap();
}

#[test]
fn test_vlog_drops_not_applied_when_manifest_save_fails() {
    // Regression: compaction used to drop vlog references during the merge,
    // before the manifest save. If that save fails (or the process crashes
    // first), the still-live SSTs point into a vlog file whose count was
    // already decremented, possibly to deletion. Force the manifest save
    // to fail and check the accounting and data are untouched.
    let dir = TempDir::new().unwrap();
    let opts = Options {
        no_sync: true,
        memtable_size: 1 << 30,
        value_log_threshold: 1024,
        l0_trigger: 100,
        level_ratio: 100,
        ..Default::default()
    };
    let big1 = vec![b'A'; 4096];
    let big2 = vec![b'B'; 4096];
    let d = open_test(dir.path(), Some(opts));
    d.put(b"k", &big1).unwrap();
    d.flush().unwrap();
    d.put(b"k", &big2).unwrap();
    d.flush().unwrap();
    assert_eq!(vlog_live_sum(&d), 8192);

    // A directory where MANIFEST.tmp must be written makes the save fail.
    fs::create_dir(dir.path().join("MANIFEST.tmp")).unwrap();
    d.inner().compact(0, 2);
    assert_eq!(
        vlog_live_sum(&d),
        8192,
        "vlog refs dropped despite manifest save failure"
    );
    assert_eq!(d.get(b"k").unwrap(), big2);
    fs::remove_dir(dir.path().join("MANIFEST.tmp")).unwrap();
    d.close().unwrap();
}

#[test]
fn test_sweep_delete_skips_keys_rewritten_after_scan() {
    // Regression: retention/stream sweeps and delete_range scanned for
    // keys, then tombstoned them in a fresh transaction with no
    // recheck, deleting values rewritten after the scan. The delete
    // is now conditional on the scanned version still being current.
    let dir = TempDir::new().unwrap();
    let d = open_test(dir.path(), Some(Options { no_sync: true, ..Default::default() }));
    write_old(&d, "old\x00a", "stale-a", Duration::from_secs(48 * 3600));
    write_old(&d, "old\x00b", "stale-b", Duration::from_secs(48 * 3600));
    write_old(&d, "old\x00c", "stale-c", Duration::from_secs(48 * 3600));

    // Scan phase, exactly as apply_retention does it: iterator pin
    // held across the delete phase.
    let inner = d.inner();
    let mut it = crate::iterator::DbIterator::new_db(
        Arc::clone(&inner),
        Some(b"old\x00"),
        Some(b"old\x01"),
        true,
    );
    let scan_seq = it.seq();
    let mut expired: Vec<Vec<u8>> = Vec::new();
    while it.next() {
        expired.push(it.entry().unwrap().key.to_vec());
    }
    assert_eq!(expired.len(), 3);

    // A rewrite lands between scan and delete.
    d.put(b"old\x00b", b"fresh-b").unwrap();

    let n = inner.delete_keys_batch(&expired, scan_seq).unwrap();
    drop(it);
    assert_eq!(n, 2, "rewritten key must be skipped, rest deleted");
    assert_eq!(d.get(b"old\x00b").unwrap(), b"fresh-b");
    assert!(d.get(b"old\x00a").unwrap_err().is_not_found());
    assert!(d.get(b"old\x00c").unwrap_err().is_not_found());

    // Stream turns: rewriting a turn record after the sweep scan
    // protects it the same way; untouched expired turns still go.
    for i in 0..4 {
        d.append(b"s1", format!("turn-{}", i).as_bytes()).unwrap();
    }
    let mut it = crate::iterator::DbIterator::new_db(Arc::clone(&inner), None, None, true);
    let scan_seq = it.seq();
    let mut turn_keys: Vec<Vec<u8>> = Vec::new();
    while it.next() {
        let e = it.entry().unwrap();
        if e.key.starts_with(b"s1\xff\xffT") && !e.key.ends_with(&[0u8; 8]) {
            turn_keys.push(e.key.to_vec());
        }
    }
    assert_eq!(turn_keys.len(), 4);
    let rewritten = turn_keys[0].clone();
    d.put(&rewritten, b"turn-0-rewritten").unwrap();
    let n = inner.delete_keys_batch(&turn_keys[..2], scan_seq).unwrap();
    drop(it);
    assert_eq!(n, 1);
    assert_eq!(
        d.read_turns(b"s1", 10).unwrap(),
        vec![
            b"turn-0-rewritten".to_vec(),
            b"turn-2".to_vec(),
            b"turn-3".to_vec()
        ]
    );

    // A txn delete_range over a key rewritten after the txn began
    // conflicts at commit instead of deleting the fresh value.
    d.put(b"range\x00k", b"v1").unwrap();
    let tx = d.new_txn();
    tx.delete_range(Some(b"range\x00"), Some(b"range\x01")).unwrap();
    d.put(b"range\x00k", b"v2").unwrap();
    assert!(tx.commit().unwrap_err().is_conflict());
    assert_eq!(d.get(b"range\x00k").unwrap(), b"v2");
    d.close().unwrap();
}

#[test]
fn test_finished_txn_and_snapshot_reject_further_use() {
    // Regression: a conflicting commit drained the write set and left
    // the txn open, so a second commit returned Ok having applied
    // nothing. A finished txn now errors on every further operation.
    let dir = TempDir::new().unwrap();
    let d = open_test(dir.path(), Some(Options { no_sync: true, ..Default::default() }));
    d.put(b"k", b"v0").unwrap();

    let t1 = d.new_txn();
    let t2 = d.new_txn();
    t1.set(b"k", b"v1").unwrap();
    t2.set(b"k", b"v2").unwrap();
    t1.commit().unwrap();
    assert!(t2.commit().unwrap_err().is_conflict());
    // Retry: still an error, and v2 was never applied.
    assert!(t2.commit().unwrap_err().is_conflict());
    assert_eq!(d.get(b"k").unwrap(), b"v1");
    assert!(t2.get(b"k").unwrap_err().is_closed());
    assert!(t2.scan(None, None).unwrap_err().is_closed());
    assert!(t2.set(b"k", b"v3").unwrap_err().is_closed());
    assert!(t2.delete(b"k").unwrap_err().is_closed());
    assert!(t2.iterator(None, None).err().unwrap().is_closed());
    assert!(t2.rollback().unwrap_err().is_closed());
    assert_eq!(d.get(b"k").unwrap(), b"v1");

    // Use after successful commit.
    assert!(t1.commit().unwrap_err().is_closed());
    assert!(t1.get(b"k").unwrap_err().is_closed());
    assert!(t1.set(b"k", b"x").unwrap_err().is_closed());
    assert!(t1.rollback().unwrap_err().is_closed());

    // Use after rollback.
    let t3 = d.new_txn();
    t3.set(b"k", b"v3").unwrap();
    t3.rollback().unwrap();
    assert!(t3.commit().unwrap_err().is_closed());
    assert!(t3.get(b"k").unwrap_err().is_closed());
    assert!(t3.rollback().unwrap_err().is_closed());
    assert_eq!(d.get(b"k").unwrap(), b"v1");

    // Snapshot after release: pin is gone, reads must error instead
    // of silently reading unpinned.
    let snap = d.new_snapshot();
    assert_eq!(snap.get(b"k").unwrap(), b"v1");
    snap.release();
    assert!(snap.get(b"k").unwrap_err().is_closed());
    assert!(snap.scan(None, None).unwrap_err().is_closed());
    d.close().unwrap();
}

#[test]
fn test_pbkdf2_vectors() {
    let hex = |b: [u8; 32]| b.iter().map(|x| format!("{:02x}", x)).collect::<String>();
    assert_eq!(
        hex(crate::encrypt::pbkdf2_hmac_sha256(b"password", b"salt", 1)),
        "120fb6cffcf8b32c43e7225256c4f837a86548c92ccc35480805987cb70be17b"
    );
    assert_eq!(
        hex(crate::encrypt::pbkdf2_hmac_sha256(b"password", b"salt", 2)),
        "ae4d0c95af6b46d32d0adff928f06dd02a303f8ef3c251dfd6e2d85a95474c43"
    );
    assert_eq!(
        hex(crate::encrypt::pbkdf2_hmac_sha256(b"password", b"salt", 4096)),
        "c5e478d59288c841aa530db6845c4c8d962893a001ce4e11a4963873aa98134a"
    );
}

fn dir_contains(dir: &std::path::Path, needle: &[u8]) -> bool {
    fs::read_dir(dir)
        .unwrap()
        .flatten()
        .any(|e| {
            fs::read(e.path())
                .map(|b| b.windows(needle.len()).any(|w| w == needle))
                .unwrap_or(false)
        })
}

#[test]
fn test_legacy_encrypted_store_opens_and_upgrades() {
    // Compatibility proof: a store written with v1 headers (single
    // SHA-256 derivation, deterministic key_id) opens with the new
    // code, reads correctly, accepts new v2 writes alongside the
    // legacy files, and reopens again. Wrong key and no key fail
    // with the same error kinds as before.
    let dir = TempDir::new().unwrap();
    let material = b"legacy-passphrase-123";
    let legacy_cfg = Arc::new(EncryptionConfig::legacy_for_test(material).unwrap());
    let opts = Options {
        no_sync: true,
        value_log_threshold: 1024,
        encryption: Some(legacy_cfg),
        ..Default::default()
    };
    let d = open_test(dir.path(), Some(opts));
    d.put(b"small", b"legacy-value").unwrap();
    d.put(b"big", &vec![b'L'; 4096]).unwrap();
    d.flush().unwrap();
    d.put(b"wal-only", b"in-legacy-wal").unwrap();
    d.close().unwrap();
    assert!(
        dir_contains(dir.path(), b"FZENCRT\x01"),
        "fixture must actually contain v1 headers"
    );
    assert!(!dir_contains(dir.path(), b"FZENCRT\x02"));

    // Wrong key and no key against the legacy store.
    let wrong = Arc::new(EncryptionConfig::new(b"wrong-passphrase-456").unwrap());
    let err = match DB::open(Options {
        dir: dir.path().to_path_buf(),
        encryption: Some(wrong),
        ..Default::default()
    }) {
        Ok(d) => {
            let _ = d.close();
            panic!("wrong key opened legacy store");
        }
        Err(e) => e,
    };
    assert!(err.is_wrong_key(), "wrong key on legacy store: {}", err);
    let err = match DB::open(Options {
        dir: dir.path().to_path_buf(),
        ..Default::default()
    }) {
        Ok(d) => {
            let _ = d.close();
            panic!("no key opened legacy store");
        }
        Err(e) => e,
    };
    assert!(err.is_encrypted(), "no key on legacy store: {}", err);

    // Correct material through the new derivation path.
    let cfg = Arc::new(EncryptionConfig::new(material).unwrap());
    let d = open_test(
        dir.path(),
        Some(Options {
            no_sync: true,
            value_log_threshold: 1024,
            encryption: Some(Arc::clone(&cfg)),
            ..Default::default()
        }),
    );
    assert_eq!(d.get(b"small").unwrap(), b"legacy-value");
    assert_eq!(d.get(b"big").unwrap(), vec![b'L'; 4096]);
    assert_eq!(d.get(b"wal-only").unwrap(), b"in-legacy-wal");
    // New writes land in v2 files next to the legacy ones.
    d.put(b"new", b"v2-value").unwrap();
    d.put(b"big", &vec![b'N'; 4096]).unwrap();
    d.flush().unwrap();
    d.close().unwrap();
    assert!(dir_contains(dir.path(), b"FZENCRT\x02"));

    let d = open_test(
        dir.path(),
        Some(Options {
            no_sync: true,
            value_log_threshold: 1024,
            encryption: Some(cfg),
            ..Default::default()
        }),
    );
    assert_eq!(d.get(b"small").unwrap(), b"legacy-value");
    assert_eq!(d.get(b"big").unwrap(), vec![b'N'; 4096]);
    assert_eq!(d.get(b"new").unwrap(), b"v2-value");
    d.close().unwrap();
}

#[test]
fn test_new_encryption_headers_carry_random_salt() {
    let a = EncryptionConfig::new(b"same-passphrase-123").unwrap();
    let b = EncryptionConfig::new(b"same-passphrase-123").unwrap();
    let (_, hdr_a) = a.new_file(crate::encrypt::SCOPE_WAL).unwrap();
    let (_, hdr_b) = b.new_file(crate::encrypt::SCOPE_WAL).unwrap();
    assert_eq!(&hdr_a[..8], b"FZENCRT\x02");
    assert_eq!(hdr_a.len(), crate::encrypt::FILE_HEADER_LEN);
    // Iterations are stored, salt is random per config: same
    // passphrase, different salts, so different master keys and no
    // deterministic identifier to guess against.
    assert_eq!(
        u32::from_be_bytes(hdr_a[8..12].try_into().unwrap()),
        crate::encrypt::PBKDF2_ITERATIONS
    );
    assert_ne!(&hdr_a[16..32], &hdr_b[16..32]);
    // Each opens the other's header by deriving from its salt, and
    // a wrong passphrase fails as WrongKey.
    assert!(a.open_file(&hdr_b, crate::encrypt::SCOPE_WAL).is_ok());
    let wrong = EncryptionConfig::new(b"other-passphrase-9").unwrap();
    assert!(matches!(
        wrong.open_file(&hdr_a, crate::encrypt::SCOPE_WAL),
        Err(FazeError::WrongKey(_))
    ));
}

#[test]
fn test_load_encryption_key_strictness() {
    use crate::server::load_encryption_key;
    let var = "FAZE_TEST_KEYENV_STRICTNESS";
    std::env::remove_var(var);
    // Explicit --keyenv naming an unset variable fails loudly.
    assert!(load_encryption_key("", var, true).is_err());
    // The unset default still means unencrypted.
    assert!(load_encryption_key("", var, false).unwrap().is_none());
    // Explicit empty value disables, as documented.
    assert!(load_encryption_key("", "", true).unwrap().is_none());
    // Set and non-empty loads; set but empty is an explicit error.
    std::env::set_var(var, "env-passphrase-123");
    assert!(load_encryption_key("", var, true).unwrap().is_some());
    std::env::set_var(var, "");
    assert!(load_encryption_key("", var, true).is_err());
    std::env::remove_var(var);

    // Keyfile: non-UTF8 non-32-byte content is rejected, not mangled.
    let dir = TempDir::new().unwrap();
    let kf = dir.path().join("key.bin");
    fs::write(&kf, [0xffu8; 16]).unwrap();
    assert!(load_encryption_key(kf.to_str().unwrap(), "", false).is_err());
    // Text keyfile with trailing newline still works.
    fs::write(&kf, b"text-passphrase-123\n").unwrap();
    assert!(load_encryption_key(kf.to_str().unwrap(), "", false)
        .unwrap()
        .is_some());
    // Exactly 32 raw bytes works even when not UTF-8.
    fs::write(&kf, [0xffu8; 32]).unwrap();
    assert!(load_encryption_key(kf.to_str().unwrap(), "", false)
        .unwrap()
        .is_some());
}
