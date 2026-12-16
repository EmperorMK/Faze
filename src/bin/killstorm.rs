use faze::{DB, FazeError, Options};
use std::io::Write;
use std::path::PathBuf;
use std::process;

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

// rounds: return (len, fill_byte) for a given round and key index, deterministic
fn shape(r: u32, i: usize) -> (usize, u8) {
    let n = 96 * 1024 + ((r as usize + i) % 9) * 8192;
    (n, b'a' + (r % 26) as u8)
}

fn usage() -> ! {
    eprintln!("usage: killstorm storm <dir> <rounds> | killstorm verify <dir> <acklog>");
    process::exit(2);
}

fn fatal<E: std::fmt::Display>(what: &str, err: E) -> ! {
    eprintln!("killstorm: {}: {}", what, err);
    process::exit(1);
}

/// Parse one ack log line. The storm process is killed mid-write
/// by design, so the last line is routinely torn: a partial or
/// malformed ACK line is ignored, never a panic. Only a complete
/// "ACK <round> <key> <len> <char>" line counts, and its shape
/// must match what that round would have written.
fn parse_ack(line: &str) -> Option<(u32, usize, usize, u8)> {
    let rest = line.strip_prefix("ACK ")?;
    let p: Vec<&str> = rest.split_whitespace().collect();
    if p.len() != 4 {
        return None;
    }
    let r: u32 = p[0].parse().ok()?;
    let i: usize = p[1].parse().ok()?;
    let n: usize = p[2].parse().ok()?;
    let c = *p[3].as_bytes().first()?;
    if i >= 12 || p[3].len() != 1 {
        return None;
    }
    let (want_n, want_c) = shape(r, i);
    if n != want_n || c != want_c {
        return None;
    }
    Some((r, i, n, c))
}

fn main() {
    let args: Vec<String> = std::env::args_os()
        .skip(1)
        .map(|a| match a.to_str() {
            Some(t) => t.to_string(),
            None => usage(),
        })
        .collect();
    if args.len() != 3 {
        usage();
    }
    match args[0].as_str() {
        "storm" => {
            // storm <dir> <rounds>
            let rounds: u32 = match args[2].parse() {
                Ok(r) => r,
                Err(_) => usage(),
            };
            let db = match DB::open(opts(&args[1])) {
                Ok(db) => db,
                Err(e) => fatal("open", e),
            };
            for r in 0..rounds {
                for i in 0..12usize {
                    let (n, c) = shape(r, i);
                    let v = vec![c; n];
                    if let Err(e) = db.put(&key(i), &v) {
                        fatal("put", e);
                    }
                    println!("ACK {} {} {} {}", r, i, n, c as char);
                    let _ = std::io::stdout().flush();
                }
            }
            if let Err(e) = db.close() {
                fatal("close", e);
            }
            println!("DONE");
        }
        "verify" => {
            // verify <dir> <acklog>
            // read acklog: newest ack per key; torn lines ignored
            let mut best: Vec<Option<(u32, usize, u8)>> = vec![None; 12];
            let txt = match std::fs::read_to_string(&args[2]) {
                Ok(t) => t,
                Err(e) => fatal("read acklog", e),
            };
            for line in txt.lines() {
                if let Some((r, i, n, c)) = parse_ack(line) {
                    best[i] = Some((r, n, c));
                }
            }
            let db = match DB::open(opts(&args[1])) {
                Ok(db) => db,
                Err(e) => fatal("open", e),
            };
            let mut bad = 0usize;
            for i in 0..12usize {
                match db.get(&key(i)) {
                    Err(FazeError::NotFound) if best[i].is_none() => {
                        // Never acked: the kill landed before this
                        // key's first write. Absent is correct.
                    }
                    Err(e) => {
                        println!("ANOMALY key {} read error: {}", i, e);
                        bad += 1;
                    }
                    Ok(v) => {
                        // accept the newest ack'd version or any LATER valid version (unacked writes may have landed)
                        let mut ok = false;
                        let ack_r = best[i].map(|(r, _, _)| r).unwrap_or(0);
                        for r in ack_r..ack_r.saturating_add(2000) {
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
                    if let Err(e) = db.put(&key(i), &v) {
                        fatal("put", e);
                    }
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
            // A verifier that always exits 0 verifies nothing for
            // the script driving it.
            if bad > 0 || bad2 > 0 {
                process::exit(1);
            }
        }
        _ => usage(),
    }
}

#[cfg(test)]
mod tests {
    use super::parse_ack;

    #[test]
    fn torn_ack_lines_are_ignored_not_panics() {
        // Complete line for round 0 key 0: shape is (98304, 'a').
        assert_eq!(parse_ack("ACK 0 0 98304 a"), Some((0, 0, 98304, b'a')));
        // Torn tails of every shape.
        assert_eq!(parse_ack("ACK"), None);
        assert_eq!(parse_ack("ACK 12"), None);
        assert_eq!(parse_ack("ACK 12 3"), None);
        assert_eq!(parse_ack("ACK 12 3 106496"), None);
        assert_eq!(parse_ack("ACK 12 3 106496 m extra"), None);
        assert_eq!(parse_ack("ACK x y z w"), None);
        assert_eq!(parse_ack("ACK 0 99 98304 a"), None);
        assert_eq!(parse_ack("ACK 0 0 123 a"), None);
        assert_eq!(parse_ack("ACK 0 0 98304 b"), None);
        assert_eq!(parse_ack("DONE"), None);
        assert_eq!(parse_ack(""), None);
    }
}
