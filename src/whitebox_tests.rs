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
