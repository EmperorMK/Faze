use std::hint::black_box;
use std::io::{self, BufWriter, Write};
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use faze::core::{EntryRef, KIND_PUT};
use faze::memtable::Memtable;
use faze::server::{ScanCursor, Server};
use faze::sst::{Reader, Writer};
use faze::wal::{self, RecordRef, WAL};
use faze::{EncryptionConfig, Options, DB};
use tempfile::TempDir;

struct BenchResult {
    name: &'static str,
    iters: u64,
    ns_per_op: f64,
    extra: String,
}

fn bench_loop<F>(name: &'static str, min_duration: Duration, min_iters: u64, mut f: F) -> BenchResult
where
    F: FnMut(u64),
{
    // Warmup
    f(0);

    let mut iters = 1u64.max(min_iters / 4).max(1);
    loop {
        let start = Instant::now();
        for i in 0..iters {
            f(i);
        }
        let elapsed = start.elapsed();
        if (elapsed >= min_duration && iters >= min_iters) || iters >= 5_000_000 {
            let ns_per_op = elapsed.as_secs_f64() * 1e9 / (iters as f64);
            return BenchResult {
                name,
                iters,
                ns_per_op,
                extra: String::new(),
            };
        }
        if elapsed.as_nanos() < 1_000_000 {
            iters *= 10;
        } else {
            let factor = (min_duration.as_secs_f64() / elapsed.as_secs_f64()).clamp(1.5, 8.0);
            iters = ((iters as f64 * factor) as u64).max(iters + 1);
        }
    }
}

fn bench_batch_iter<Run>(
    name: &'static str,
    target_duration: Duration,
    min_batch: u64,
    mut batch: Run,
) -> BenchResult
where
    Run: FnMut(u64) -> Duration,
{
    let mut n = min_batch.max(1);
    loop {
        let elapsed = batch(n);
        if elapsed >= target_duration || n >= 2_000_000 {
            let ns_per_op = elapsed.as_secs_f64() * 1e9 / (n as f64);
            return BenchResult {
                name,
                iters: n,
                ns_per_op,
                extra: String::new(),
            };
        }
        let scale = if elapsed.as_nanos() < 500_000 {
            10.0
        } else {
            (target_duration.as_secs_f64() / elapsed.as_secs_f64() * 1.25).clamp(2.0, 10.0)
        };
        n = ((n as f64 * scale) as u64).max(n + 1);
    }
}

fn enc_bytes_n(n: usize) -> Vec<u8> {
    (0..n).map(|i| b'a' + (i % 26) as u8).collect()
}

fn deep_bench_db(rounds: usize) -> (TempDir, DB) {
    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        memtable_size: 32 << 10,
        l0_trigger: 4,
        sst_max_size: 32 << 10,
        ..Default::default()
    })
    .unwrap();
    let val = vec![b'v'; 64];
    for _ in 0..rounds {
        for i in 0..400 {
            let key = format!("k{:06}", i * 20);
            d.put(key.as_bytes(), &val).unwrap();
        }
    }
    d.compact_full();
    (dir, d)
}

fn l0_bench_db(rounds: usize) -> (TempDir, DB) {
    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        memtable_size: 32 << 10,
        l0_trigger: 64,
        ..Default::default()
    })
    .unwrap();
    let val = vec![b'v'; 64];
    for _ in 0..rounds {
        for i in 0..400 {
            let key = format!("k{:06}", i * 20);
            d.put(key.as_bytes(), &val).unwrap();
        }
    }
    (dir, d)
}

fn copy_bench_db() -> (TempDir, DB) {
    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        value_log_threshold: 1 << 20,
        ..Default::default()
    })
    .unwrap();
    let val = vec![b'x'; 2 << 20];
    for i in 0..100 {
        let key = format!("k{:04}", i);
        d.put(key.as_bytes(), &val).unwrap();
    }
    (dir, d)
}

fn enc_bench_load(enc: bool, n: usize) -> (TempDir, DB) {
    let dir = TempDir::new().unwrap();
    let encryption = if enc {
        Some(Arc::new(EncryptionConfig::new(b"bench key material").unwrap()))
    } else {
        None
    };
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        memtable_size: 4 << 20,
        no_sync: true,
        encryption,
        ..Default::default()
    })
    .unwrap();
    let val = enc_bytes_n(128);
    for i in 0..n {
        let key = format!("user:{:08}", i);
        d.put(key.as_bytes(), &val).unwrap();
    }
    (dir, d)
}

fn server_bench_db() -> (TempDir, DB) {
    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        memtable_size: 1 << 26,
        ..Default::default()
    })
    .unwrap();
    for i in 0..10000 {
        let key = format!("key:{:06}", i);
        d.put(key.as_bytes(), b"v").unwrap();
    }
    (dir, d)
}

fn run_all(filter: Option<&str>) -> Vec<BenchResult> {
    let mut results = Vec::new();
    let matches = |name: &str| -> bool {
        let Some(f) = filter else {
            return true;
        };
        name.to_lowercase().contains(&f.to_lowercase())
    };
    let dur = Duration::from_millis(600);

    // 1. Put (durable)
    if matches("BenchmarkPut") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();
        results.push(bench_loop("BenchmarkPut", Duration::from_millis(400), 1000, |i| {
            let key = format!("k{:07}", i);
            d.put(key.as_bytes(), b"v").unwrap();
        }));
        d.close().unwrap();
    }

    // 2. PutNoSync
    if matches("BenchmarkPutNoSync") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            no_sync: true,
            ..Default::default()
        })
        .unwrap();
        results.push(bench_loop("BenchmarkPutNoSync", dur, 50_000, |i| {
            let key = format!("n{:07}", i);
            d.put(key.as_bytes(), b"v").unwrap();
        }));
        d.close().unwrap();
    }

    // 3. Keys (100k)
    if matches("BenchmarkKeys") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            no_sync: true,
            ..Default::default()
        })
        .unwrap();
        for i in 0..100_000 {
            let key = format!("key{:06}", i);
            d.put(key.as_bytes(), b"v").unwrap();
        }
        results.push(bench_loop("BenchmarkKeys", dur, 10, |_| {
            let ks = d.keys(None, None).unwrap();
            assert_eq!(ks.len(), 100_000);
            black_box(ks);
        }));
        d.close().unwrap();
    }

    // 4. Get (100k)
    if matches("BenchmarkGet") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            no_sync: true,
            ..Default::default()
        })
        .unwrap();
        let keys: Vec<Vec<u8>> = (0..100_000).map(|i| format!("k{:07}", i).into_bytes()).collect();
        for k in &keys {
            d.put(k, b"v").unwrap();
        }
        results.push(bench_loop("BenchmarkGet", dur, 50_000, |i| {
            let v = d.get(&keys[(i as usize) % 100_000]).unwrap();
            black_box(v);
        }));
        d.close().unwrap();
    }

    // 5. PutParallel (2 threads)
    if matches("BenchmarkPutParallel") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            ..Default::default()
        })
        .unwrap();
        let cnt = Arc::new(AtomicI64::new(0));
        let iters_per_thread = 10_000u64;
        let start = Instant::now();
        let h1 = {
            let d = d.clone();
            let cnt = Arc::clone(&cnt);
            std::thread::spawn(move || {
                for _ in 0..iters_per_thread {
                    let n = cnt.fetch_add(1, Ordering::Relaxed) + 1;
                    d.put(format!("p{:07}", n).as_bytes(), b"v").unwrap();
                }
            })
        };
        for _ in 0..iters_per_thread {
            let n = cnt.fetch_add(1, Ordering::Relaxed) + 1;
            d.put(format!("p{:07}", n).as_bytes(), b"v").unwrap();
        }
        h1.join().unwrap();
        let elapsed = start.elapsed();
        let total = iters_per_thread * 2;
        results.push(BenchResult {
            name: "BenchmarkPutParallel",
            iters: total,
            ns_per_op: elapsed.as_secs_f64() * 1e9 / (total as f64),
            extra: String::new(),
        });
        d.close().unwrap();
    }

    // 6. PutParallelGroupCommit (2 threads, 2ms delay)
    if matches("BenchmarkPutParallelGroupCommit") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            group_commit_delay: Duration::from_millis(2),
            ..Default::default()
        })
        .unwrap();
        let cnt = Arc::new(AtomicI64::new(0));
        let iters_per_thread = 1000u64;
        let start = Instant::now();
        let h1 = {
            let d = d.clone();
            let cnt = Arc::clone(&cnt);
            std::thread::spawn(move || {
                for _ in 0..iters_per_thread {
                    let n = cnt.fetch_add(1, Ordering::Relaxed) + 1;
                    d.put(format!("g{:07}", n).as_bytes(), b"v").unwrap();
                }
            })
        };
        for _ in 0..iters_per_thread {
            let n = cnt.fetch_add(1, Ordering::Relaxed) + 1;
            d.put(format!("g{:07}", n).as_bytes(), b"v").unwrap();
        }
        h1.join().unwrap();
        let elapsed = start.elapsed();
        let total = iters_per_thread * 2;
        results.push(BenchResult {
            name: "BenchmarkPutParallelGroupCommit",
            iters: total,
            ns_per_op: elapsed.as_secs_f64() * 1e9 / (total as f64),
            extra: String::new(),
        });
        d.close().unwrap();
    }

    // 7. Has (100k)
    if matches("BenchmarkHas") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            no_sync: true,
            ..Default::default()
        })
        .unwrap();
        let keys: Vec<Vec<u8>> = (0..100_000).map(|i| format!("k{:07}", i).into_bytes()).collect();
        for k in &keys {
            d.put(k, b"v").unwrap();
        }
        results.push(bench_loop("BenchmarkHas", dur, 50_000, |i| {
            let ok = d.has(&keys[(i as usize) % 100_000]).unwrap();
            assert!(ok);
            black_box(ok);
        }));
        d.close().unwrap();
    }

    // 8. CompactFull
    if matches("BenchmarkCompactFull") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            memtable_size: 64 << 10,
            l0_trigger: 2,
            level_ratio: 4,
            block_cache_bytes: 1 << 20,
            ..Default::default()
        })
        .unwrap();
        let val = vec![b'x'; 200];
        for i in 0..40_000 {
            d.put(format!("key{:06}", i).as_bytes(), &val).unwrap();
        }
        // Let background flusher drain just like Go's compactBenchDB
        std::thread::sleep(Duration::from_millis(50));
        let start = Instant::now();
        d.compact_full();
        let elapsed = start.elapsed();
        results.push(BenchResult {
            name: "BenchmarkCompactFull",
            iters: 1,
            ns_per_op: elapsed.as_secs_f64() * 1e9,
            extra: "single-pass".to_string(),
        });
        d.close().unwrap();
    }

    // 9-11. VLog Get / Scan / Keys
    if matches("BenchmarkGetVLog") || matches("BenchmarkScanVLog") || matches("BenchmarkKeysVLog") {
        let (_dir, d) = copy_bench_db();
        if matches("BenchmarkGetVLog") {
            results.push(bench_loop("BenchmarkGetVLog", dur, 50, |_| {
                let v = d.get(b"k0050").unwrap();
                black_box(v);
            }));
        }
        if matches("BenchmarkScanVLog") {
            results.push(bench_loop("BenchmarkScanVLog", Duration::from_millis(800), 3, |_| {
                let out = d.scan(None, None).unwrap();
                assert_eq!(out.len(), 100);
                black_box(out);
            }));
        }
        if matches("BenchmarkKeysVLog") {
            results.push(bench_loop("BenchmarkKeysVLog", dur, 1000, |_| {
                let out = d.keys(None, None).unwrap();
                assert_eq!(out.len(), 100);
                black_box(out);
            }));
        }
        d.close().unwrap();
    }

    // 12-14 & 19-20. Deep + TxnGet
    if matches("BenchmarkDeep") || matches("BenchmarkTxnGet") {
        let (_dir, d) = deep_bench_db(30);
        let miss: Vec<Vec<u8>> = (0..512).map(|i| format!("k{:06}", i * 15 + 7).into_bytes()).collect();
        let hit: Vec<Vec<u8>> = (0..400).map(|i| format!("k{:06}", i * 20).into_bytes()).collect();
        let val = vec![b'v'; 64];

        if matches("BenchmarkDeepGetMiss") {
            results.push(bench_loop("BenchmarkDeepGetMiss", dur, 50_000, |i| {
                let res = d.get(&miss[(i as usize) % miss.len()]);
                assert!(res.unwrap_err().is_not_found());
            }));
        }
        if matches("BenchmarkDeepGetHitDeep") {
            results.push(bench_loop("BenchmarkDeepGetHitDeep", dur, 50_000, |i| {
                let v = d.get(&hit[(i as usize) % hit.len()]).unwrap();
                debug_assert_eq!(v, val);
                black_box(v);
            }));
        }
        if matches("BenchmarkDeepScanNarrow") {
            results.push(bench_loop("BenchmarkDeepScanNarrow", dur, 5000, |_| {
                let es = d.scan(Some(b"k003000"), Some(b"k003500")).unwrap();
                assert!(!es.is_empty());
                black_box(es);
            }));
        }
        if matches("BenchmarkTxnGetMiss") {
            let tx = d.new_txn();
            results.push(bench_loop("BenchmarkTxnGetMiss", dur, 50_000, |i| {
                let res = tx.get(&miss[(i as usize) % miss.len()]);
                assert!(res.unwrap_err().is_not_found());
            }));
            tx.commit().unwrap();
        }
        if matches("BenchmarkTxnGetHit") {
            let tx = d.new_txn();
            results.push(bench_loop("BenchmarkTxnGetHit", dur, 50_000, |i| {
                let v = tx.get(&hit[(i as usize) % hit.len()]).unwrap();
                black_box(v);
            }));
            tx.commit().unwrap();
        }
        d.close().unwrap();
    }

    // 15. PutRotating
    if matches("BenchmarkPutRotating") {
        let dir = TempDir::new().unwrap();
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            memtable_size: 16 << 10,
            no_sync: true,
            ..Default::default()
        })
        .unwrap();
        let val = vec![b'v'; 64];
        results.push(bench_loop("BenchmarkPutRotating", dur, 10_000, |i| {
            let key = format!("t{:07}", i);
            d.put(key.as_bytes(), &val).unwrap();
        }));
        d.close().unwrap();
    }

    // 16-18. L0 GetMiss, GetHit, Scan
    if matches("BenchmarkL0") {
        let (_dir, d) = l0_bench_db(12);
        let miss: Vec<Vec<u8>> = (0..400).map(|i| format!("k{:06}", i * 20 + 10).into_bytes()).collect();
        let hit: Vec<Vec<u8>> = (0..400).map(|i| format!("k{:06}", i * 20).into_bytes()).collect();
        let ranges: Vec<(Vec<u8>, Vec<u8>)> = (0..40)
            .map(|i| {
                (
                    format!("k{:06}", i * 100).into_bytes(),
                    format!("k{:06}", i * 100 + 180).into_bytes(),
                )
            })
            .collect();

        if matches("BenchmarkL0GetMiss") {
            results.push(bench_loop("BenchmarkL0GetMiss", dur, 50_000, |i| {
                assert!(d.get(&miss[(i as usize) % 400]).unwrap_err().is_not_found());
            }));
        }
        if matches("BenchmarkL0GetHit") {
            results.push(bench_loop("BenchmarkL0GetHit", dur, 50_000, |i| {
                let v = d.get(&hit[(i as usize) % 400]).unwrap();
                debug_assert_eq!(v.len(), 64);
                black_box(v);
            }));
        }
        if matches("BenchmarkL0Scan") {
            results.push(bench_loop("BenchmarkL0Scan", dur, 2000, |i| {
                let (ref s, ref e) = ranges[(i as usize) % 40];
                let out = d.scan(Some(s), Some(e)).unwrap();
                black_box(out);
            }));
        }
        d.close().unwrap();
    }

    // 21-28. Encryption benchmarks (plain & sealed)
    for (label, sync) in [
        ("BenchmarkDurablePut", true),
        ("BenchmarkSealedPutNoSync", false),
    ] {
        for enc in [false, true] {
            let full = if enc {
                format!("{}/sealed", label)
            } else {
                format!("{}/plain", label)
            };
            if !matches(&full) {
                continue;
            }
            let dir = TempDir::new().unwrap();
            let encryption = if enc {
                Some(Arc::new(EncryptionConfig::new(b"bench key material").unwrap()))
            } else {
                None
            };
            let d = DB::open(Options {
                dir: dir.path().to_path_buf(),
                memtable_size: 4 << 20,
                no_sync: !sync,
                encryption,
                ..Default::default()
            })
            .unwrap();
            let val = enc_bytes_n(128);
            let min_iters = if sync { 500 } else { 20_000 };
            let r = bench_loop(
                Box::leak(full.into_boxed_str()),
                Duration::from_millis(400),
                min_iters,
                |i| {
                    let k = format!("user:{:08}", i);
                    d.put(k.as_bytes(), &val).unwrap();
                },
            );
            results.push(r);
            d.close().unwrap();
        }
    }

    for enc in [false, true] {
        let name_get = if enc {
            "BenchmarkPointGet/sealed"
        } else {
            "BenchmarkPointGet/plain"
        };
        let name_scan = if enc {
            "BenchmarkScan10k/sealed"
        } else {
            "BenchmarkScan10k/plain"
        };
        if matches(name_get) || matches(name_scan) {
            let (_dir, d) = enc_bench_load(enc, 20_000);
            let keys: Vec<Vec<u8>> = (0..20_000).map(|i| format!("user:{:08}", i).into_bytes()).collect();
            if matches(name_get) {
                results.push(bench_loop(name_get, dur, 50_000, |i| {
                    let v = d.get(&keys[(i as usize) % 20_000]).unwrap();
                    black_box(v);
                }));
            }
            if matches(name_scan) {
                results.push(bench_loop(name_scan, dur, 20, |_| {
                    let out = d.scan(Some(&keys[0]), Some(&keys[10_000])).unwrap();
                    black_box(out);
                }));
            }
            d.close().unwrap();
        }
    }

    // 29-31. Server benchmarks
    if matches("BenchmarkServer") {
        let (dir, d) = server_bench_db();
        let srv = Server::new(d.clone(), String::new(), dir.path().display().to_string());
        if matches("BenchmarkServerDBSize") {
            results.push(bench_loop("BenchmarkServerDBSize", dur, 50, |_| {
                let n = srv.key_count().unwrap();
                assert_eq!(n, 10_000);
                black_box(n);
            }));
        }
        if matches("BenchmarkServerScanPage100") {
            let mut bw = BufWriter::new(io::sink());
            results.push(bench_loop("BenchmarkServerScanPage100", dur, 5000, |_| {
                assert!(srv.scan_reply(&mut bw, &ScanCursor::Start, b"*", 100));
                bw.flush().unwrap();
            }));
        }
        if matches("BenchmarkServerKeysAll") {
            let mut bw = BufWriter::new(io::sink());
            results.push(bench_loop("BenchmarkServerKeysAll", dur, 50, |_| {
                assert!(srv.keys_reply(&mut bw, b"*"));
                bw.flush().unwrap();
            }));
        }
        d.close().unwrap();
    }

    // 32-34. Memtable arena benchmarks
    if matches("BenchmarkMemtablePut") {
        results.push(bench_batch_iter(
            "BenchmarkMemtablePut",
            dur,
            1000,
            |n| {
                let m = Memtable::new();
                let ents: Vec<(Vec<u8>, Vec<u8>, u64)> = (0..n as usize)
                    .map(|i| {
                        let mut k = vec![0u8; 9];
                        k[0..8].copy_from_slice(&(i as u64).to_le_bytes());
                        k[8] = b'-';
                        (k, vec![0u8; 64], (i + 1) as u64)
                    })
                    .collect();
                let start = Instant::now();
                for (ref k, ref v, s) in &ents {
                    m.put(k, v, *s, KIND_PUT, 0);
                }
                start.elapsed()
            },
        ));
    }
    if matches("BenchmarkMemtableGet") {
        let m = Memtable::new();
        let val = [0u8; 64];
        for i in 0..100_000usize {
            let mut k = [0u8; 9];
            k[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            k[8] = b'-';
            m.put(&k, &val, (i + 1) as u64, KIND_PUT, 0);
        }
        let probes: Vec<[u8; 9]> = (0..4096usize)
            .map(|i| {
                let mut k = [0u8; 9];
                k[0..8].copy_from_slice(&(i as u64).to_le_bytes());
                k[8] = b'-';
                k
            })
            .collect();
        results.push(bench_loop("BenchmarkMemtableGet", dur, 100_000, |i| {
            let j = (i as usize) % probes.len();
            let hit = m.get(&probes[j], (j + 1) as u64).unwrap();
            black_box(hit.seq);
        }));
    }
    if matches("BenchmarkMemtableIterWalk") {
        let m = Memtable::new();
        let val = [0u8; 64];
        for i in 0..50_000usize {
            let mut k = [0u8; 9];
            k[0..8].copy_from_slice(&(i as u64).to_le_bytes());
            k[8] = b'-';
            m.put(&k, &val, (i + 1) as u64, KIND_PUT, 0);
        }
        results.push(bench_loop("BenchmarkMemtableIterWalk", dur, 50, |_| {
            let mut count = 0usize;
            let mut it = m.iter();
            while it.advance() {
                black_box(it.entry().seq);
                count += 1;
            }
            assert_eq!(count, 50_000);
        }));
    }

    // 35-36. SST IterWalkCached / IterWalkUncached
    if matches("BenchmarkIterWalk") {
        let dir = TempDir::new().unwrap();
        let p = dir.path().join("walk.sst");
        {
            let mut w = Writer::create(&p, 0, None).unwrap();
            let val = vec![b'v'; 512];
            for i in 0..400usize {
                let k = format!("key{:04}", i);
                w.add(EntryRef {
                    key: k.as_bytes(),
                    value: &val,
                    seq: (i + 1) as u64,
                    kind: KIND_PUT,
                    write_time: 0,
                });
            }
            w.finish().unwrap();
        }
        let r = Reader::open(&p, None, 0).unwrap();
        if matches("BenchmarkIterWalkCached") {
            results.push(bench_loop("BenchmarkIterWalkCached", dur, 2000, |_| {
                let mut it = r.iter();
                let mut n = 0;
                while it.next_with(&r) {
                    n += 1;
                }
                assert_eq!(n, 400);
            }));
        }
        if matches("BenchmarkIterWalkUncached") {
            results.push(bench_loop("BenchmarkIterWalkUncached", dur, 200, |_| {
                let mut it = r.iter_uncached();
                let mut n = 0;
                while it.next_with(&r) {
                    n += 1;
                }
                assert_eq!(n, 400);
            }));
        }
        r.close();
    }

    // 37-38. SST WriterAddSingleVersion / WriterAddMultiVersion
    for (name, versions) in [
        ("BenchmarkWriterAddSingleVersion", 1usize),
        ("BenchmarkWriterAddMultiVersion", 2usize),
    ] {
        if !matches(name) {
            continue;
        }
        let dir = TempDir::new().unwrap();
        let val = [0u8; 64];
        let r = bench_batch_iter(
            name,
            Duration::from_millis(400),
            1000,
            |n| {
                let keys: Vec<Vec<u8>> = (0..n as usize)
                    .map(|i| format!("key-{:08}", i / versions).into_bytes())
                    .collect();
                let mut w = Writer::create(&dir.path().join("b.sst"), 0, None).unwrap();
                let start = Instant::now();
                for i in 0..n {
                    w.add(EntryRef {
                        key: &keys[i as usize],
                        value: &val,
                        seq: n + 1 - i,
                        kind: KIND_PUT,
                        write_time: 0,
                    });
                }
                let elapsed = start.elapsed();
                let _ = w.finish();
                elapsed
            },
        );
        results.push(r);
    }

    // 39. WALEncryptedAppend
    if matches("BenchmarkWALEncryptedAppend") {
        let cfg = EncryptionConfig::new(b"bench-secret").unwrap();
        let dir = TempDir::new().unwrap();
        let w = WAL::open(&wal::segment_path(dir.path()), false, Some(&cfg)).unwrap();
        let val = [0u8; 64];
        let mut e = EntryRef {
            key: b"key-000000123",
            value: &val,
            seq: 1,
            kind: KIND_PUT,
            write_time: 1_700_000_000_123_456_789,
        };
        results.push(bench_loop("BenchmarkWALEncryptedAppend", dur, 10_000, |i| {
            e.seq = i + 1;
            w.append(RecordRef {
                seq: i + 1,
                entries: std::slice::from_ref(&e),
            })
            .unwrap();
        }));
        w.close().unwrap();
    }

    results
}

fn main() {
    let filter: Option<String> = std::env::args()
        .skip(1)
        .find(|s| !s.starts_with('-'));
    println!("{:<36} {:>10} {:>14} {}", "Benchmark", "Iters", "ns/op", "Note");
    println!("{}", "-".repeat(74));
    let results = run_all(filter.as_deref());
    for r in results {
        println!(
            "{:<36} {:>10} {:>14.1} {}",
            r.name, r.iters, r.ns_per_op, r.extra
        );
    }
}
