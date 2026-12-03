use faze::{DB, Options};
use std::io::Write;
use std::path::PathBuf;

fn opts(dir: &str) -> Options {
    Options {
        dir: PathBuf::from(dir),
        value_log_threshold: 64 * 1024,
        memtable_size: 256 * 1024,
        wal_checkpoint_bytes: 2 << 20,
        sst_max_size: 256 * 1024,
        l0_trigger: 2,
        ..Default::default()
    }
}

fn key(i: usize) -> [u8; 8] {
    let mut k = *b"sess:000";
    k[5] = b'0' + (i / 100) as u8;
    k[6] = b'0' + ((i / 10) % 10) as u8;
    k[7] = b'0' + (i % 10) as u8;
    k
}

// rounds: return (len, fill_byte) for a given round and key index — deterministic
fn shape(r: u32, i: usize) -> (usize, u8) {
    let n = 96 * 1024 + ((r as usize + i) % 9) * 8192;
    (n, b'a' + (r % 26) as u8)
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    match args[1].as_str() {
        "storm" => {
            // storm <dir> <rounds>
            let db = DB::open(opts(&args[2])).expect("open");
            let rounds: u32 = args[3].parse().unwrap();
            for r in 0..rounds {
                for i in 0..12usize {
                    let (n, c) = shape(r, i);
                    let v = vec![c; n];
                    db.put(&key(i), &v).expect("put");
                    println!("ACK {} {} {} {}", r, i, n, c as char);
                    let _ = std::io::stdout().flush();
                }
            }
            db.close().expect("close");
            println!("DONE");
        }
        "verify" => {
            // verify <dir> <acklog>
            // read acklog: newest ack per key
            let mut best: Vec<Option<(u32, usize, u8)>> = vec![None; 12];
            let txt = std::fs::read_to_string(&args[3]).unwrap();
            for line in txt.lines() {
                if let Some(rest) = line.strip_prefix("ACK ") {
                    let p: Vec<&str> = rest.split_whitespace().collect();
                    let r: u32 = p[0].parse().unwrap();
                    let i: usize = p[1].parse().unwrap();
                    let n: usize = p[2].parse().unwrap();
                    let c: u8 = p[3].as_bytes()[0];
                    best[i] = Some((r, n, c));
                }
            }
            let db = DB::open(opts(&args[2])).expect("open");
            let mut bad = 0usize;
            for i in 0..12usize {
                match db.get(&key(i)) {
                    Err(e) => {
                        println!("ANOMALY key {} read error: {}", i, e);
                        bad += 1;
                    }
                    Ok(v) => {
                        // accept the newest ack'd version or any LATER valid version (unacked writes may have landed)
                        let mut ok = false;
                        let ack_r = best[i].map(|(r, _, _)| r).unwrap_or(0);
                        for r in ack_r..ack_r + 2000u32 {
                            let (n, c) = shape(r, i);
                            if v.len() == n && v.iter().all(|&b| b == c) {
                                ok = true;
                                break;
                            }
                        }
                        if !ok {
                            println!(
                                "ANOMALY key {} read {} bytes, expected shape of a version >= ack round {}",
                                i,
                                v.len(),
                                ack_r
                            );
                            bad += 1;
                        }
                    }
                }
            }
            if bad == 0 {
                println!("VERIFY-OK post-kill reads all valid");
            } else {
                println!("VERIFY-FAILED anomalies={}", bad);
            }
            // GC phase: more rewrites to force compaction + vlog gc, then verify again
            for r in 900000..900100u32 {
                for i in 0..12usize {
                    let (n, _) = shape(r, i);
                    let v = vec![b'z'; n];
                    db.put(&key(i), &v).expect("put");
                }
            }
            db.compact_full();
            let mut bad2 = 0usize;
            for i in 0..12usize {
                match db.get(&key(i)) {
                    Ok(v) => {
                        let (n, _) = shape(900099, i);
                        if v.len() != n || !v.iter().all(|&b| b == b'z') {
                            println!("GC-LOSS key {} read {} bytes after gc", i, v.len());
                            bad2 += 1;
                        }
                    }
                    Err(e) => {
                        println!("GC-ERR key {} read error: {}", i, e);
                        bad2 += 1;
                    }
                }
            }
            if bad2 == 0 {
                println!("GC-OK post-gc reads all valid");
            } else {
                println!("GC-FAILED losses={}", bad2);
            }
            let _ = db.close();
        }
        _ => panic!("usage: storm|verify"),
    }
}
