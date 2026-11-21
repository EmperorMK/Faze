use std::path::{Path, PathBuf};
use std::process;
use std::time::{Duration, Instant};

use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use rand::rngs::StdRng;
use rand::seq::SliceRandom;
use rand::SeedableRng;
use serde_json::{json, Map, Value};

use faze::server::load_encryption_key;
use faze::{repair, verify, FazeError, Options, DB};

fn enc_bytes(b: &[u8]) -> Value {
    match std::str::from_utf8(b) {
        Ok(s) => json!({ "v": s }),
        Err(_) => json!({ "v_b64": BASE64_STD.encode(b) }),
    }
}

fn emit(v: &Value) {
    match serde_json::to_string(v) {
        Ok(s) => println!("{}", s),
        Err(e) => {
            eprintln!("error: {}", e);
            process::exit(1);
        }
    }
}

fn fatal_err<E: std::fmt::Display>(err: E) -> ! {
    eprintln!("error: {}", err);
    process::exit(1);
}

fn need(args: &[String], n: usize) {
    if args.len() < n {
        eprintln!("missing arguments for {:?}", args[0]);
        process::exit(2);
    }
}

fn usage() -> ! {
    eprint!(
        "faze - a tiny LSM key/value database

  faze --dir DIR put KEY VALUE
  faze --dir DIR get KEY
  faze --dir DIR delete KEY
  faze --dir DIR scan START END
  faze --dir DIR stats
  faze --dir DIR verify             check manifest, ssts, wal and vlog extents
  faze --dir DIR repair             clamp the manifest's vlog_live to the files' real sizes
  faze --dir DIR compact --full   compact every level down to the bottom
  faze --dir DIR backup DSTDIR
  faze --dir DIR restore BACKUPDIR NEWDIR
  faze --dir DIR bench N
  faze --dir DIR demo

  pass --keyfile FILE (or set FAZE_MASTER_KEY) with any command on an
  encrypted database; a database opened with encryption enabled writes
  every file sealed under that key.

  add -json to get, scan, stats, put and delete for machine-readable
  output on stdout (agents and scripts); binary keys/values are emitted
  as base64 \"<field>_b64\" fields.
"
    );
    process::exit(2);
}

struct CliFlags {
    dir: String,
    nosync: bool,
    profile: String,
    json_out: bool,
    keyfile: String,
    keyenv: String,
    args: Vec<String>,
}

fn parse_flags() -> CliFlags {
    let mut cfg = CliFlags {
        dir: "faze-data".to_string(),
        nosync: false,
        profile: String::new(),
        json_out: false,
        keyfile: String::new(),
        keyenv: "FAZE_MASTER_KEY".to_string(),
        args: Vec::new(),
    };

    let raw: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < raw.len() {
        let a = &raw[i];
        if a == "--" {
            cfg.args.extend_from_slice(&raw[i + 1..]);
            break;
        }
        if !a.starts_with('-') || a == "-" {
            cfg.args.extend_from_slice(&raw[i..]);
            break;
        }
        let trimmed = a.trim_start_matches('-');
        let (name, eq_val) = match trimmed.split_once('=') {
            Some((k, v)) => (k, Some(v.to_string())),
            None => (trimmed, None),
        };
        match name {
            "h" | "help" => usage(),
            "nosync" => {
                cfg.nosync = match eq_val {
                    Some(v) => v == "true" || v == "1" || v == "t" || v == "T",
                    None => true,
                };
            }
            "json" => {
                cfg.json_out = match eq_val {
                    Some(v) => v == "true" || v == "1" || v == "t" || v == "T",
                    None => true,
                };
            }
            "dir" | "profile" | "keyfile" | "keyenv" => {
                let val = if let Some(v) = eq_val {
                    v
                } else {
                    i += 1;
                    if i >= raw.len() {
                        eprintln!("flag needs an argument: -{}", name);
                        process::exit(2);
                    }
                    raw[i].clone()
                };
                match name {
                    "dir" => cfg.dir = val,
                    "profile" => cfg.profile = val,
                    "keyfile" => cfg.keyfile = val,
                    "keyenv" => cfg.keyenv = val,
                    _ => unreachable!(),
                }
            }
            other => {
                eprintln!("flag provided but not defined: -{}", other);
                usage();
            }
        }
        i += 1;
    }
    cfg
}

fn fmt_duration_ms(d: Duration) -> String {
    let ms = (d.as_secs_f64() * 1000.0).round() as u128;
    if ms >= 1000 {
        format!("{:.3}s", (ms as f64) / 1000.0)
    } else {
        format!("{}ms", ms)
    }
}

fn run_bench(d: &DB, n: usize) {
    let mut keys: Vec<Vec<u8>> = (0..n)
        .map(|i| {
            let mut k = vec![0u8; 16];
            k[..8].copy_from_slice(&(i as u64).to_be_bytes());
            k
        })
        .collect();

    let start = Instant::now();
    for k in &keys {
        if let Err(e) = d.put(k, k) {
            fatal_err(e);
        }
    }
    let wt = start.elapsed();

    let mut rng = StdRng::seed_from_u64(1);
    keys.shuffle(&mut rng);

    let start = Instant::now();
    for k in &keys {
        if let Err(e) = d.get(k) {
            fatal_err(e);
        }
    }
    let rt = start.elapsed();

    let start = Instant::now();
    let ents = match d.scan(None, None) {
        Ok(e) => e,
        Err(e) => fatal_err(e),
    };
    let st = start.elapsed();

    println!(
        "writes: {} in {} ({:.0} ops/s)",
        n,
        fmt_duration_ms(wt),
        (n as f64) / wt.as_secs_f64().max(1e-9)
    );
    println!(
        "reads:  {} in {} ({:.0} ops/s)",
        n,
        fmt_duration_ms(rt),
        (n as f64) / rt.as_secs_f64().max(1e-9)
    );
    println!("scan:   {} keys in {}", ents.len(), fmt_duration_ms(st));
    print!("{}", d.stats());
}

fn run_demo(d: &DB) {
    for i in 0..20000usize {
        let k = format!("user:{:06}", i);
        let v = format!("value-{}", i);
        if let Err(e) = d.put(k.as_bytes(), v.as_bytes()) {
            fatal_err(e);
        }
    }
    if let Ok(ents) = d.scan(Some(b"user:000100"), Some(b"user:000105")) {
        for e in ents {
            println!(
                "{} = {}",
                String::from_utf8_lossy(&e.key),
                String::from_utf8_lossy(&e.value)
            );
        }
    }
    let t = d.new_txn();
    let v = match t.get(b"user:000007") {
        Ok(v) => v,
        Err(e) => fatal_err(e),
    };
    println!("txn read: {}", String::from_utf8_lossy(&v));
    t.set(b"user:000007", b"value-7-updated");
    if let Err(e) = t.commit() {
        fatal_err(e);
    }
    if let Ok(v2) = d.get(b"user:000007") {
        println!("after commit: {}", String::from_utf8_lossy(&v2));
    }
    print!("{}", d.stats());
}

fn main() {
    let flags = parse_flags();
    let enc_cfg = match load_encryption_key(&flags.keyfile, &flags.keyenv) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("faze: {}", e);
            process::exit(2);
        }
    };
    if flags.args.is_empty() {
        usage();
    }
    let cmd = flags.args[0].as_str();

    if cmd == "verify" {
        let sts = match verify(Path::new(&flags.dir), enc_cfg.as_deref()) {
            Ok(s) => s,
            Err(e) => fatal_err(e),
        };
        let mut bad = 0usize;
        let mut files = Vec::with_capacity(sts.len());
        for st in &sts {
            let mut f = Map::new();
            f.insert("name".into(), json!(st.name));
            f.insert("kind".into(), json!(st.kind));
            f.insert("ok".into(), json!(st.err.is_none()));
            if let Some(ref e) = st.err {
                f.insert("error".into(), json!(e.to_string()));
                bad += 1;
            }
            if !st.note.is_empty() {
                f.insert("note".into(), json!(st.note));
            }
            files.push(Value::Object(f));
            if flags.json_out {
                continue;
            }
            if let Some(ref e) = st.err {
                println!("FAIL {:<16} {:<9} {}", st.name, st.kind, e);
            } else {
                let note = if st.note.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", st.note)
                };
                println!("ok   {:<16} {:<9}{}", st.name, st.kind, note);
            }
        }
        if flags.json_out {
            emit(&json!({ "ok": bad == 0, "bad": bad, "files": files }));
            return;
        }
        if bad > 0 {
            println!("verify: {} file(s) failed", bad);
            process::exit(1);
        }
        println!("verify: all files pass");
        return;
    }

    if cmd == "repair" {
        let acts = match repair(Path::new(&flags.dir), enc_cfg.as_deref()) {
            Ok(a) => a,
            Err(e) => fatal_err(e),
        };
        if acts.is_empty() {
            println!("repair: manifest already consistent");
        } else {
            for a in &acts {
                println!("{}", a);
            }
        }
        return;
    }

    let mut opts = Options {
        dir: PathBuf::from(&flags.dir),
        no_sync: flags.nosync,
        encryption: enc_cfg.clone(),
        ..Default::default()
    };
    if !flags.profile.is_empty() {
        if let Err(e) = opts.apply_profile_name(&flags.profile) {
            eprintln!("faze: {}", e);
            process::exit(2);
        }
    }
    let d = match DB::open(opts) {
        Ok(db) => db,
        Err(e) => fatal_err(e),
    };

    match cmd {
        "put" => {
            need(&flags.args, 3);
            if let Err(e) = d.put(flags.args[1].as_bytes(), flags.args[2].as_bytes()) {
                fatal_err(e);
            }
            if flags.json_out {
                emit(&json!({ "ok": true, "key": enc_bytes(flags.args[1].as_bytes()) }));
            } else {
                println!("ok {}", flags.args[1]);
            }
        }
        "get" => {
            need(&flags.args, 2);
            match d.get(flags.args[1].as_bytes()) {
                Ok(v) => {
                    if flags.json_out {
                        emit(&json!({
                            "found": true,
                            "key": enc_bytes(flags.args[1].as_bytes()),
                            "value": enc_bytes(&v),
                        }));
                    } else {
                        println!("{}", String::from_utf8_lossy(&v));
                    }
                }
                Err(FazeError::NotFound) => {
                    if flags.json_out {
                        emit(&json!({
                            "found": false,
                            "key": enc_bytes(flags.args[1].as_bytes()),
                        }));
                    } else {
                        println!("not found");
                    }
                    let _ = d.close();
                    process::exit(1);
                }
                Err(e) => fatal_err(e),
            }
        }
        "delete" => {
            need(&flags.args, 2);
            if let Err(e) = d.delete(flags.args[1].as_bytes()) {
                fatal_err(e);
            }
            if flags.json_out {
                emit(&json!({ "ok": true, "key": enc_bytes(flags.args[1].as_bytes()) }));
            } else {
                println!("deleted {}", flags.args[1]);
            }
        }
        "scan" => {
            need(&flags.args, 3);
            let ents = match d.scan(Some(flags.args[1].as_bytes()), Some(flags.args[2].as_bytes())) {
                Ok(e) => e,
                Err(e) => fatal_err(e),
            };
            if flags.json_out {
                let entries: Vec<Value> = ents
                    .iter()
                    .map(|e| json!({ "key": enc_bytes(&e.key), "value": enc_bytes(&e.value) }))
                    .collect();
                emit(&json!({ "count": entries.len(), "entries": entries }));
            } else {
                for e in ents {
                    println!(
                        "{} = {}",
                        String::from_utf8_lossy(&e.key),
                        String::from_utf8_lossy(&e.value)
                    );
                }
            }
        }
        "stats" => {
            let st = d.stats();
            if flags.json_out {
                let levels: Vec<Value> = st
                    .levels
                    .iter()
                    .map(|l| json!({ "level": l.level, "files": l.files, "bytes": l.bytes }))
                    .collect();
                emit(&json!({
                    "levels": levels,
                    "wal_bytes": st.wal_bytes,
                    "memtable_bytes": st.memtable_bytes,
                    "visible_seq": st.visible_seq,
                    "l0_files": st.l0_files,
                    "compact_pending": st.compact_pending,
                    "oldest_snapshot_seq": st.oldest_snapshot_seq,
                    "tombstones": st.tombstones,
                    "tombstone_bytes": st.tombstone_bytes,
                }));
            } else {
                print!("{}", st);
            }
        }
        "backup" => {
            need(&flags.args, 2);
            let start = Instant::now();
            if let Err(e) = d.backup(Path::new(&flags.args[1])) {
                fatal_err(e);
            }
            println!(
                "backup written to {} in {}",
                flags.args[1],
                fmt_duration_ms(start.elapsed())
            );
        }
        "restore" => {
            need(&flags.args, 3);
            let nd = match DB::restore(
                Path::new(&flags.args[1]),
                Path::new(&flags.args[2]),
                Options {
                    dir: PathBuf::from(&flags.args[2]),
                    encryption: enc_cfg,
                    ..Default::default()
                },
            ) {
                Ok(n) => n,
                Err(e) => fatal_err(e),
            };
            println!("restored; spot check:");
            let ents = match nd.scan(None, None) {
                Ok(e) => e,
                Err(e) => fatal_err(e),
            };
            println!("{} keys visible", ents.len());
            let _ = nd.close();
        }
        "compact" => {
            if flags.args.len() == 2 && flags.args[1] == "--full" {
                d.compact_full();
                println!("compacted every level down to the bottom");
            } else {
                usage();
            }
        }
        "bench" => {
            need(&flags.args, 2);
            let n: usize = match flags.args[1].parse() {
                Ok(v) => v,
                Err(e) => fatal_err(e),
            };
            run_bench(&d, n);
        }
        "demo" => {
            run_demo(&d);
        }
        _ => usage(),
    }

    let _ = d.close();
}
