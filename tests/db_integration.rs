use std::collections::BTreeMap;
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::thread;

use rand::rngs::StdRng;
use rand::{Rng, SeedableRng};
use tempfile::TempDir;

use faze::verify;
use faze::{EncryptionConfig, FazeError, Options, DB};

fn open_db(dir: &Path, mut opts: Options) -> DB {
    opts.dir = dir.to_path_buf();
    DB::open(opts).unwrap()
}

#[test]
fn test_has_and_keys_only_and_sorted_bounds() {
    let dir = TempDir::new().unwrap();
    let d = open_db(
        dir.path(),
        Options {
            value_log_threshold: 4096,
            memtable_size: 4096,
            l0_trigger: 2,
            level_ratio: 2,
            no_sync: true,
            ..Default::default()
        },
    );
    assert!(!d.has(b"missing").unwrap());
    d.put(b"a", b"1").unwrap();
    assert!(d.has(b"a").unwrap());
    d.delete(b"a").unwrap();
    assert!(!d.has(b"a").unwrap());

    // Keys-only must succeed even for large VLog values and sorted levels must respect scan/iter bounds
    let big = vec![b'B'; 8192];
    for i in 0..100 {
        let k = format!("sk{:04}", i);
        let v: &[u8] = if i % 10 == 0 { &big } else { b"small" };
        d.put(k.as_bytes(), v).unwrap();
    }
    d.compact_full();

    let keys = d.keys(Some(b"sk0010"), Some(b"sk0020")).unwrap(); // [start, end)
    assert_eq!(keys.len(), 10);
    assert_eq!(keys[0], b"sk0010");
    assert_eq!(keys[9], b"sk0019");

    let ents = d.scan(Some(b"sk0010"), Some(b"sk0020")).unwrap(); // [start, end]
    assert_eq!(ents.len(), 11);
    assert_eq!(ents[10].key, b"sk0020");

    // Iterator & Transaction Get
    let tx = d.new_txn();
    assert!(tx.get(b"nope").unwrap_err().is_not_found());
    tx.set(b"sk0015", b"ov").unwrap();
    assert_eq!(tx.get(b"sk0015").unwrap(), b"ov");
    tx.delete(b"sk0016").unwrap();
    assert!(tx.get(b"sk0016").unwrap_err().is_not_found());

    {
        let mut it = tx.iterator(Some(b"sk0014"), Some(b"sk0018")).unwrap();
        let mut got = Vec::new();
        while it.next() {
            let e = it.entry().unwrap();
            got.push((e.key.to_vec(), e.value.to_vec()));
        }
        assert!(it.err().is_none());
        assert_eq!(
            got,
            vec![
                (b"sk0014".to_vec(), b"small".to_vec()),
                (b"sk0015".to_vec(), b"ov".to_vec()),
                (b"sk0017".to_vec(), b"small".to_vec()),
            ]
        );
    }
    tx.rollback().unwrap();
    d.close().unwrap();
}

#[test]
fn test_flush_compaction_snapshot_occ_backup_concurrency() {
    let dir = TempDir::new().unwrap();
    let opts = Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        memtable_size: 8 << 10,
        l0_trigger: 2,
        level_ratio: 2,
        max_level: 4,
        sst_max_size: 32 << 10,
        ..Default::default()
    };
    let d = DB::open(opts.clone()).unwrap();
    for i in 0..5000 {
        d.put(
            format!("k{:06}", i).as_bytes(),
            format!("payload-{:04}", i).as_bytes(),
        )
        .unwrap();
    }
    for i in (0..2500).step_by(2) {
        d.put(
            format!("k{:06}", i).as_bytes(),
            format!("updated-{}", i).as_bytes(),
        )
        .unwrap();
    }
    for i in 2500..3000 {
        d.delete(format!("k{:06}", i).as_bytes()).unwrap();
    }
    let st = d.stats();
    let total_files: usize = st.levels.iter().map(|l| l.files).sum();
    assert!(total_files >= 2);
    assert_eq!(d.scan(None, None).unwrap().len(), 4500);
    assert_eq!(d.get(b"k000002").unwrap(), b"updated-2");
    assert!(d.get(b"k002700").unwrap_err().is_not_found());

    // Snapshot isolation + OCC conflicts
    let snap = d.new_snapshot();
    d.put(b"k000002", b"newer").unwrap();
    assert_eq!(snap.get(b"k000002").unwrap(), b"updated-2");
    assert_eq!(d.get(b"k000002").unwrap(), b"newer");
    snap.release();

    let t1 = d.new_txn();
    let t2 = d.new_txn();
    assert_eq!(t1.get(b"k000002").unwrap(), b"newer");
    assert_eq!(t2.get(b"k000002").unwrap(), b"newer");
    t1.set(b"k000002", b"t1").unwrap();
    t2.set(b"k000002", b"t2").unwrap();
    t1.commit().unwrap();
    assert!(t2.commit().unwrap_err().is_conflict());

    // Backup & Restore
    let bk = TempDir::new().unwrap();
    d.backup(bk.path()).unwrap();
    d.put(b"after-bk", b"1").unwrap();
    let rst = TempDir::new().unwrap();
    let d2 = DB::restore(bk.path(), rst.path(), Options::default()).unwrap();
    assert_eq!(d2.get(b"k000002").unwrap(), b"t1");
    assert!(d2.get(b"after-bk").unwrap_err().is_not_found());
    d2.close().unwrap();

    // Concurrent writers + readers
    let mut hs = Vec::new();
    for w in 0..4 {
        let dc = d.clone();
        hs.push(thread::spawn(move || {
            for i in 0..500 {
                let k = format!("cw{}-{:05}", w, i);
                dc.put(k.as_bytes(), k.as_bytes()).unwrap();
            }
        }));
    }
    for _ in 0..2 {
        let dc = d.clone();
        hs.push(thread::spawn(move || {
            for _ in 0..200 {
                let s = dc.new_snapshot();
                let _ = s.scan(None, None).unwrap();
                s.release();
            }
        }));
    }
    for h in hs {
        h.join().unwrap();
    }
    assert_eq!(d.get(b"cw3-00499").unwrap(), b"cw3-00499");
    d.close().unwrap();
}

#[test]
fn test_encrypted_end_to_end_and_verify() {
    let dir = TempDir::new().unwrap();
    let cfg = Arc::new(EncryptionConfig::new(b"secret-master-key-1234").unwrap());
    let wrong = Arc::new(EncryptionConfig::new(b"wrong-master-key-56789").unwrap());

    let d = open_db(
        dir.path(),
        Options {
            encryption: Some(Arc::clone(&cfg)),
            memtable_size: 4096,
            l0_trigger: 2,
            value_log_threshold: 2048,
            ..Default::default()
        },
    );
    for i in 0..100 {
        let k = format!("secret-key-{:03}", i);
        let v = format!("secret-val-{:03}-plaintext-needle", i);
        d.put(k.as_bytes(), v.as_bytes()).unwrap();
    }
    d.put(b"big-secret", &vec![b'Q'; 4096]).unwrap();
    d.compact_full();
    d.close().unwrap();

    // Verify no plaintext needles appear on disk in MANIFEST/SST/WAL/VLog
    for entry in fs::read_dir(dir.path()).unwrap().flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name == "LOCK" {
            continue;
        }
        let raw = fs::read(entry.path()).unwrap();
        assert!(
            !raw.windows(b"plaintext-needle".len())
                .any(|w| w == b"plaintext-needle"),
            "plaintext leaked in {}",
            name
        );
        assert!(
            !raw.windows(16).any(|w| w == &[b'Q'; 16]),
            "vlog plaintext leaked in {}",
            name
        );
    }

    // Opening without key or with wrong key must fail appropriately
    let e_none = DB::open(Options {
        dir: dir.path().to_path_buf(),
        ..Default::default()
    });
    assert!(matches!(e_none, Err(FazeError::Encrypted(_))));

    let e_wrong = DB::open(Options {
        dir: dir.path().to_path_buf(),
        encryption: Some(wrong),
        ..Default::default()
    });
    assert!(matches!(e_wrong, Err(FazeError::WrongKey(_))));

    // Verify offline with correct key
    let statuses = verify(dir.path(), Some(&cfg)).unwrap();
    assert!(!statuses.is_empty());
    assert!(statuses.iter().all(|s| s.ok && s.err.is_none()));

    // Backup & Restore encrypted
    let d2 = open_db(
        dir.path(),
        Options {
            encryption: Some(Arc::clone(&cfg)),
            ..Default::default()
        },
    );
    assert_eq!(d2.get(b"big-secret").unwrap().len(), 4096);
    let bk = TempDir::new().unwrap();
    d2.backup(bk.path()).unwrap();
    d2.close().unwrap();

    let rst = TempDir::new().unwrap();
    let d3 = DB::restore(
        bk.path(),
        rst.path(),
        Options {
            encryption: Some(Arc::clone(&cfg)),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        d3.get(b"secret-key-042").unwrap(),
        b"secret-val-042-plaintext-needle"
    );
    assert_eq!(d3.get(b"big-secret").unwrap().len(), 4096);
    d3.close().unwrap();
}

#[test]
fn test_verify_corrupt_missing_orphan_and_wal_note() {
    let dir = TempDir::new().unwrap();
    let d = open_db(
        dir.path(),
        Options {
            memtable_size: 2048,
            ..Default::default()
        },
    );
    for i in 0..80 {
        d.put(format!("vk{:03}", i).as_bytes(), &[b'x'; 64]).unwrap();
    }
    d.close().unwrap();

    let healthy = verify(dir.path(), None).unwrap();
    assert!(healthy.iter().all(|s| s.ok));

    // Add orphan + append garbage to WAL
    fs::write(dir.path().join("00009999.sst"), b"bad").unwrap();
    let wp = dir.path().join("wal.log");
    let mut f = OpenOptions::new().append(true).open(&wp).unwrap();
    f.write_all(b"corrupt-tail").unwrap();
    drop(f);

    let after = verify(dir.path(), None).unwrap();
    let orph = after.iter().find(|s| s.name == "00009999.sst").unwrap();
    assert!(!orph.ok);
    let wal_st = after.iter().find(|s| s.kind == "wal").unwrap();
    assert!(wal_st.ok);
    assert!(wal_st.note.contains("corrupt tail"));
}

#[test]
fn test_pre_v4_compat_fixture() {
    let src = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testdata/pre-v4");
    assert!(src.exists(), "missing testdata/pre-v4");
    let dir = TempDir::new().unwrap();
    for entry in fs::read_dir(&src).unwrap().flatten() {
        fs::copy(entry.path(), dir.path().join(entry.file_name())).unwrap();
    }
    let opts = Options {
        dir: dir.path().to_path_buf(),
        retention: vec![faze::RetentionRule {
            prefix: b"sess\x00".to_vec(),
            max_age: std::time::Duration::from_nanos(1),
            ..Default::default()
        }],
        retention_interval: std::time::Duration::from_millis(50),
        ..Default::default()
    };
    let d = DB::open(opts.clone()).unwrap();
    assert!(d.get(b"sess\x00s1\x00t\x00000000").unwrap().starts_with(b"old-turn-"));
    assert_eq!(d.get(b"sess\x00s1\x00t\x00999999").unwrap(), b"late-turn-1-in-wal");
    d.put(b"sess\x00s1\x00t\x00999999", b"new-turn").unwrap();
    d.close().unwrap();

    let d2 = DB::open(opts).unwrap();
    assert_eq!(d2.get(b"sess\x00s1\x00t\x00999999").unwrap(), b"new-turn");
    assert!(d2.get(b"sess\x00s2\x00t\x00000000").unwrap().starts_with(b"old-turn-"));
    d2.close().unwrap();
}

#[test]
fn test_randomized_model_btreemap_equivalence() {
    let dir = TempDir::new().unwrap();
    let opts = Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        memtable_size: 4096,
        l0_trigger: 2,
        level_ratio: 2,
        ..Default::default()
    };
    let mut d = DB::open(opts.clone()).unwrap();
    let mut model: BTreeMap<Vec<u8>, Vec<u8>> = BTreeMap::new();
    let mut rng = StdRng::seed_from_u64(42);

    for step in 0..8000usize {
        let k = format!("mk{:04}", rng.gen_range(0..400)).into_bytes();
        match rng.gen_range(0..10) {
            0..=4 => {
                let len = rng.gen_range(1..64);
                let val: Vec<u8> = (0..len).map(|_| rng.gen_range(b'a'..=b'z')).collect();
                d.put(&k, &val).unwrap();
                model.insert(k, val);
            }
            5 => {
                d.delete(&k).unwrap();
                model.remove(&k);
            }
            6..=8 => {
                let got = d.get(&k);
                match model.get(&k) {
                    Some(exp) => assert_eq!(&got.unwrap(), exp),
                    None => assert!(got.unwrap_err().is_not_found()),
                }
            }
            _ => {
                let a = rng.gen_range(0..400);
                let b = rng.gen_range(a..400);
                let s = format!("mk{:04}", a).into_bytes();
                let e = format!("mk{:04}", b).into_bytes();
                let got: Vec<(Vec<u8>, Vec<u8>)> = d
                    .scan(Some(&s), Some(&e))
                    .unwrap()
                    .into_iter()
                    .map(|ent| (ent.key, ent.value))
                    .collect();
                let exp: Vec<(Vec<u8>, Vec<u8>)> = model
                    .range(s..=e)
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect();
                assert_eq!(got, exp);
            }
        }
        if step % 2000 == 1999 {
            d.close().unwrap();
            d = DB::open(opts.clone()).unwrap();
        }
    }
    let final_got: Vec<(Vec<u8>, Vec<u8>)> = d
        .scan(None, None)
        .unwrap()
        .into_iter()
        .map(|ent| (ent.key, ent.value))
        .collect();
    let final_exp: Vec<(Vec<u8>, Vec<u8>)> = model.into_iter().collect();
    assert_eq!(final_got, final_exp);
    d.close().unwrap();
}

#[test]
fn test_go_rust_on_disk_bidirectional_interop() {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    let go_bin_dir = TempDir::new().unwrap();
    let go_cli = go_bin_dir.path().join("faze-go");

    // Build Go CLI using standard toolchain if available
    let build = Command::new("go")
        .args(["build", "-o"])
        .arg(&go_cli)
        .arg("./cmd/faze")
        .current_dir(&manifest_dir)
        .output();
    let Ok(build) = build else {
        return; // Go not in PATH; skip cleanly
    };
    if !build.status.success() {
        panic!(
            "go build failed: {}",
            String::from_utf8_lossy(&build.stderr)
        );
    }

    let db_dir = TempDir::new().unwrap();
    let keyfile = TempDir::new().unwrap();
    let kf = keyfile.path().join("master.key");
    fs::write(&kf, b"interop-master-key-987654321").unwrap();

    // 1. Write in Go (including encrypted!)
    for (k, v) in [("from-go-1", "alpha"), ("from-go-2", "beta"), ("shared", "go-v1")] {
        let out = Command::new(&go_cli)
            .args(["--dir"])
            .arg(db_dir.path())
            .args(["--keyfile"])
            .arg(&kf)
            .args(["put", k, v])
            .output()
            .unwrap();
        assert!(out.status.success(), "go put failed: {:?}", out);
    }

    // 2. Open, read, update, compact in Rust
    let cfg = Arc::new(EncryptionConfig::new(b"interop-master-key-987654321").unwrap());
    let d = DB::open(Options {
        dir: db_dir.path().to_path_buf(),
        encryption: Some(Arc::clone(&cfg)),
        memtable_size: 64,
        ..Default::default()
    })
    .unwrap();
    assert_eq!(d.get(b"from-go-1").unwrap(), b"alpha");
    assert_eq!(d.get(b"from-go-2").unwrap(), b"beta");
    d.put(b"shared", b"rust-v2").unwrap();
    d.put(b"from-rust-1", b"gamma").unwrap();
    d.delete(b"from-go-2").unwrap();
    d.compact_full();
    d.close().unwrap();

    // 3. Verify & read back in Go
    let ver = Command::new(&go_cli)
        .args(["--dir"])
        .arg(db_dir.path())
        .args(["--keyfile"])
        .arg(&kf)
        .arg("verify")
        .output()
        .unwrap();
    assert!(
        ver.status.success(),
        "go verify failed: {}\n{}",
        String::from_utf8_lossy(&ver.stdout),
        String::from_utf8_lossy(&ver.stderr)
    );

    let g1 = Command::new(&go_cli)
        .args(["--dir"])
        .arg(db_dir.path())
        .args(["--keyfile"])
        .arg(&kf)
        .args(["get", "shared"])
        .output()
        .unwrap();
    assert!(g1.status.success());
    assert_eq!(String::from_utf8_lossy(&g1.stdout).trim(), "rust-v2");

    let g2 = Command::new(&go_cli)
        .args(["--dir"])
        .arg(db_dir.path())
        .args(["--keyfile"])
        .arg(&kf)
        .args(["get", "from-go-2"])
        .output()
        .unwrap();
    assert!(!g2.status.success());
}
