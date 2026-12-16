use std::path::PathBuf;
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

fn usage() -> ! {
    eprint!(
        "faze - a tiny LSM key/value database

  faze --dir DIR put KEY VALUE
  faze --dir DIR get KEY
  faze --dir DIR delete KEY
  faze --dir DIR scan START END
  faze --dir DIR stats
  faze --dir DIR verify             check manifest, ssts, wal and vlog extents
  faze --dir DIR audit              audit vlog live accounting vs real pointer entries
  faze --dir DIR repair             clamp the manifest's vlog_live to the files' real sizes
  faze --dir DIR compact --full   compact every level down to the bottom
  faze --dir DIR backup DSTDIR
  faze --dir DIR restore BACKUPDIR NEWDIR
  faze --dir DIR bench N
  faze --dir DIR demo

  flags (--dir, --nosync, --json, --profile, --keyfile, --keyenv)
  may appear before the command or after its arguments, so both
  `faze -json --dir DIR verify` and `faze --dir DIR verify -json`
  work. `--` stops flag parsing; everything after it is positional.
  Extra arguments are a usage error, never silently ignored.

  pass --keyfile FILE (or set FAZE_MASTER_KEY) with any command on an
  encrypted database; a database opened with encryption enabled writes
  every file sealed under that key.

  add -json to get, scan, stats, put, delete and verify for
  machine-readable output on stdout (agents and scripts); binary
  keys/values are emitted as base64 \"<field>_b64\" fields.

  exit codes: 0 success, 1 runtime error, missing key, or a failed
  verify/audit/dump check (in -json mode too), 2 usage error.
  demo refuses to run when any of its user:* keys already exist,
  so it can never overwrite real data.
"
    );
    process::exit(2);
}

fn usage_err(msg: String) -> ! {
    eprintln!("faze: {}", msg);
    usage();
}

/// Positional argument counts per command: (required, maximum).
/// None for an unknown command, which usage() rejects anyway.
fn arg_counts(cmd: &str) -> Option<(usize, usize)> {
    Some(match cmd {
        "put" => (2, 2),
        "get" | "delete" | "backup" | "bench" => (1, 1),
        "scan" | "restore" => (2, 2),
        "dump" => (0, 2),
        "compact" => (0, 1),
        "stats" | "verify" | "audit" | "repair" | "demo" => (0, 0),
        _ => return None,
    })
}

fn check_arg_count(cmd: &str, args: &[std::ffi::OsString]) {
    let Some((min, max)) = arg_counts(cmd) else {
        usage();
    };
    let n = args.len() - 1;
    if n < min || n > max {
        usage_err(format!(
            "{} takes {} argument(s), got {}",
            cmd,
            if min == max {
                min.to_string()
            } else {
                format!("{} to {}", min, max)
            },
            n
        ));
    }
}

#[cfg(unix)]
fn os_bytes(v: &std::ffi::OsString) -> Vec<u8> {
    use std::os::unix::ffi::OsStrExt;
    v.as_os_str().as_bytes().to_vec()
}

#[cfg(not(unix))]
fn os_bytes(v: &std::ffi::OsString) -> Vec<u8> {
    // Non-Unix: no byte-exact OsStr access; a non-UTF8 argument
    // becomes a usage error at the point it must be text, and
    // key/value bytes are the UTF-8 form.
    v.to_str().unwrap_or("").as_bytes().to_vec()
}

fn os_text(v: &std::ffi::OsString, what: &str) -> String {
    match v.to_str() {
        Some(t) => t.to_string(),
        None => usage_err(format!("{} is not valid UTF-8", what)),
    }
}

struct CliFlags {
    dir: PathBuf,
    nosync: bool,
    profile: String,
    json_out: bool,
    keyfile: String,
    keyenv: String,
    keyenv_explicit: bool,
    args: Vec<std::ffi::OsString>,
}

fn parse_bool_flag(name: &str, eq_val: Option<&[u8]>) -> bool {
    // The Go flag spellings this CLI has always accepted, plus
    // the explicit false spellings. Anything else is a usage
    // error instead of silently meaning false: --nosync=garbage
    // used to re-enable sync (and --json=garbage turned JSON
    // off) without a word.
    match eq_val {
        None => true,
        Some(b"true" | b"1" | b"t" | b"T" | b"TRUE" | b"True") => true,
        Some(b"false" | b"0" | b"f" | b"F" | b"FALSE" | b"False") => false,
        Some(v) => usage_err(format!(
            "invalid boolean value {:?} for -{}",
            String::from_utf8_lossy(v),
            name
        )),
    }
}

fn is_flag_like(bytes: &[u8]) -> bool {
    bytes.len() > 1 && bytes[0] == b'-' && bytes[1] != b'-' || bytes.len() > 2 && &bytes[..2] == b"--"
}

/// Apply one flag token at raw[i]; returns the next index to read.
/// Flag names must be UTF-8; values may be arbitrary bytes (a
/// non-UTF8 --dir names that directory byte-exactly).
fn apply_flag(cfg: &mut CliFlags, raw: &[std::ffi::OsString], i: usize) -> usize {
    let bytes = os_bytes(&raw[i]);
    let trimmed: &[u8] = if bytes.starts_with(b"--") {
        &bytes[2..]
    } else {
        &bytes[1..]
    };
    let (name_bytes, eq_val): (&[u8], Option<Vec<u8>>) =
        match trimmed.iter().position(|&b| b == b'=') {
            Some(pos) => (&trimmed[..pos], Some(trimmed[pos + 1..].to_vec())),
            None => (trimmed, None),
        };
    let Ok(name) = std::str::from_utf8(name_bytes) else {
        usage_err("flag name is not valid UTF-8".to_string());
    };
    match name {
        "h" | "help" => usage(),
        "nosync" => {
            cfg.nosync = parse_bool_flag(name, eq_val.as_deref());
            i + 1
        }
        "json" => {
            cfg.json_out = parse_bool_flag(name, eq_val.as_deref());
            i + 1
        }
        "dir" | "profile" | "keyfile" | "keyenv" => {
            let (val, next) = if let Some(v) = eq_val {
                (v, i + 1)
            } else if i + 1 < raw.len() {
                (os_bytes(&raw[i + 1]), i + 2)
            } else {
                usage_err(format!("flag needs an argument: -{}", name));
            };
            match name {
                "dir" => {
                    #[cfg(unix)]
                    {
                        use std::os::unix::ffi::OsStringExt;
                        cfg.dir = PathBuf::from(std::ffi::OsString::from_vec(val));
                    }
                    #[cfg(not(unix))]
                    {
                        cfg.dir = PathBuf::from(os_text(
                            &std::ffi::OsString::from(String::from_utf8_lossy(&val).into_owned()),
                            "--dir value",
                        ));
                    }
                }
                "profile" | "keyfile" | "keyenv" => {
                    let Ok(text) = String::from_utf8(val) else {
                        usage_err(format!("flag -{} value is not valid UTF-8", name));
                    };
                    match name {
                        "profile" => cfg.profile = text,
                        "keyfile" => cfg.keyfile = text,
                        _ => {
                            cfg.keyenv = text;
                            cfg.keyenv_explicit = true;
                        }
                    }
                }
                _ => unreachable!(),
            }
            next
        }
        other => usage_err(format!("flag provided but not defined: -{}", other)),
    }
}

fn parse_flags() -> CliFlags {
    let mut cfg = CliFlags {
        dir: PathBuf::from("faze-data"),
        nosync: false,
        profile: String::new(),
        json_out: false,
        keyfile: String::new(),
        keyenv: "FAZE_MASTER_KEY".to_string(),
        keyenv_explicit: false,
        args: Vec::new(),
    };

    // args_os, not args: std::env::args() panics on a non-UTF8
    // argument. Keys, values and paths are bytes and pass through
    // byte-exactly; only flag names, the command, and text flag
    // values must be UTF-8.
    let raw: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    let mut i = 0;
    let mut verbatim = false;
    // Leading flags, up to the command.
    while i < raw.len() {
        let bytes = os_bytes(&raw[i]);
        if bytes == b"--" {
            verbatim = true;
            i += 1;
            break;
        }
        if !is_flag_like(&bytes) {
            break;
        }
        i = apply_flag(&mut cfg, &raw, i);
    }
    if i >= raw.len() {
        return cfg;
    }
    let cmd = os_text(&raw[i], "command");
    cfg.args.push(raw[i].clone());
    i += 1;
    if verbatim {
        cfg.args.extend_from_slice(&raw[i..]);
        return cfg;
    }
    let (required, max) = arg_counts(&cmd).unwrap_or((0, 0));
    // Command arguments: the required positionals are taken
    // verbatim (a value may start with '-'), then known flags may
    // follow in any position, so `verify -json` and
    // `put k v -json` mean what they look like. Anything else
    // extra is a usage error instead of being ignored.
    while i < raw.len() {
        let bytes = os_bytes(&raw[i]);
        let have = cfg.args.len() - 1;
        if have < required {
            // Required positionals are verbatim, even "--" itself
            // as a key.
            cfg.args.push(raw[i].clone());
            i += 1;
        } else if bytes == b"--" {
            cfg.args.extend_from_slice(&raw[i + 1..]);
            break;
        } else if cmd == "compact" && bytes == b"--full" && have < max {
            cfg.args.push(raw[i].clone());
            i += 1;
        } else if is_flag_like(&bytes) {
            i = apply_flag(&mut cfg, &raw, i);
        } else if have < max {
            cfg.args.push(raw[i].clone());
            i += 1;
        } else {
            usage_err(format!(
                "unexpected extra argument {:?} for {}",
                String::from_utf8_lossy(&bytes),
                cmd
            ));
        }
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
    // Demo writes user:000000..user:019999. If any of those keys
    // already exists this is somebody's real database, and
    // overwriting 20000 keys to show a demo is data loss: refuse
    // before writing anything.
    for i in 0..20000usize {
        let k = format!("user:{:06}", i);
        match d.has(k.as_bytes()) {
            Ok(true) => {
                eprintln!(
                    "faze: demo refuses to run: key {} already exists; demo would overwrite user:* keys",
                    k
                );
                process::exit(1);
            }
            Ok(false) => {}
            Err(e) => fatal_err(e),
        }
    }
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
    if let Err(e) = t.set(b"user:000007", b"value-7-updated") {
        fatal_err(e);
    }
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
    let enc_cfg = match load_encryption_key(
        &flags.keyfile,
        &flags.keyenv,
        flags.keyenv_explicit,
    ) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("faze: {}", e);
            process::exit(2);
        }
    };
    if flags.args.is_empty() {
        usage();
    }
    let cmd_owned = os_text(&flags.args[0], "command");
    let cmd = cmd_owned.as_str();
    check_arg_count(cmd, &flags.args);

    if cmd == "verify" {
        let sts = match verify(&flags.dir, enc_cfg.as_deref()) {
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
            // JSON mode reports the same failure through the exit
            // code as human mode; scripts must not need to parse
            // stdout to learn the database is corrupt.
            if bad > 0 {
                process::exit(1);
            }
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
        let acts = match repair(&flags.dir, enc_cfg.as_deref()) {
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

    if cmd == "restore" {
        // Restore must not open (and lock, and create) the --dir
        // database as a side effect: `faze restore BACKUP NEW`
        // used to create and lock ./faze-data on its way through.
        let backup_dir = PathBuf::from(&flags.args[1]);
        let new_dir = PathBuf::from(&flags.args[2]);
        let mut opts = Options {
            dir: new_dir.clone(),
            no_sync: flags.nosync,
            encryption: enc_cfg,
            ..Default::default()
        };
        if !flags.profile.is_empty() {
            if let Err(e) = opts.apply_profile_name(&flags.profile) {
                eprintln!("faze: {}", e);
                process::exit(2);
            }
        }
        let nd = match DB::restore(&backup_dir, &new_dir, opts) {
            Ok(n) => n,
            Err(e) => fatal_err(e),
        };
        println!("restored; spot check:");
        let mut it = nd.new_key_iterator(None, None);
        let mut count = 0usize;
        while it.next() {
            count += 1;
        }
        if let Some(e) = it.take_err() {
            fatal_err(e);
        }
        println!("{} keys visible", count);
        let _ = nd.close();
        return;
    }

    let mut opts = Options {
        dir: flags.dir.clone(),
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
        "audit" => {
            use faze::core::{VLogPtr, KIND_VPUT};
            use faze::manifest::read_manifest;
            use std::collections::BTreeMap;
            let mut files: BTreeMap<u32, u64> = BTreeMap::new();
            if let Ok(rd) = std::fs::read_dir(&flags.dir) {
                for e in rd.flatten() {
                    let name = e.file_name().to_string_lossy().into_owned();
                    if name.starts_with("vlog-") && name.ends_with(".log") {
                        let fid: u32 = name
                            .trim_start_matches("vlog-")
                            .trim_end_matches(".log")
                            .parse()
                            .unwrap_or(0);
                        let sz = e.metadata().map(|m| m.len()).unwrap_or(0);
                        files.insert(fid, sz);
                    }
                }
            }
            let m = match read_manifest(&flags.dir, enc_cfg.as_deref()) {
                Ok(m) => m,
                Err(e) => fatal_err(e),
            };
            let mut it = d.new_raw_iterator(None, None);
            let mut live: std::collections::HashMap<u32, (i64, usize)> = Default::default();
            let mut dead: std::collections::HashMap<u32, (i64, usize, Vec<String>)> = Default::default();
            let mut keys = 0usize;
            while it.next() {
                let e = match it.entry() {
                    Some(e) => e,
                    None => break,
                };
                keys += 1;
                if e.kind == KIND_VPUT && e.value.len() == 16 {
                    if let Some(p) = VLogPtr::parse(e.value) {
                        if files.contains_key(&p.fid) {
                            let slot = live.entry(p.fid).or_insert((0, 0));
                            slot.0 += p.len as i64;
                            slot.1 += 1;
                        } else {
                            let slot = dead.entry(p.fid).or_insert((0, 0, Vec::new()));
                            slot.0 += p.len as i64;
                            slot.1 += 1;
                            if slot.2.len() < 5 {
                                slot.2.push(String::from_utf8_lossy(e.key).into_owned());
                            }
                        }
                    }
                }
            }
            let mut problems = 0usize;
            if let Some(err) = it.take_err() {
                println!("audit: iterator error: {}", err);
                problems += 1;
            }
            println!("audit: keys={} max_seq={} levels={:?} vlog_files={}", keys, m.max_seq, m.levels.iter().map(|l| l.len()).collect::<Vec<_>>(), files.len());
            for (fid, sz) in &files {
                let lv = live.get(fid).cloned().unwrap_or((0, 0));
                let mv = m.vlog_live.get(&fid.to_string()).cloned().unwrap_or(0);
                if mv != lv.0 {
                    problems += 1;
                }
                println!(
                    "fid={:<3} file={:<10} map={:<10} actual={:<10} ptrs={}",
                    fid, sz, mv, lv.0, lv.1
                );
            }
            for (fid, mv) in &m.vlog_live {
                if let Ok(f) = fid.parse::<u32>() {
                    if !files.contains_key(&f) {
                        println!("fid={:<3} map={:<10} FILE-MISSING", f, mv);
                        problems += 1;
                    }
                }
            }
            let mut dead_bytes = 0i64;
            let mut dead_ptrs = 0usize;
            for (fid, (bytes, n, sample)) in &dead {
                dead_bytes += bytes;
                dead_ptrs += n;
                println!(
                    "dead fid={:<3} ptrs={:<5} bytes={:<10} sample={:?}",
                    fid, n, bytes, sample
                );
            }
            println!("audit: dead_ptrs={} dead_bytes={}", dead_ptrs, dead_bytes);
            if dead_ptrs > 0 {
                problems += 1;
            }
            // Audit is a check: findings exit 1 so scripts and CI
            // see them without parsing the report.
            if problems > 0 {
                println!("audit: FAILED problems={}", problems);
                let _ = d.close();
                process::exit(1);
            }
        }
        "dump" => {
            use faze::manifest::read_manifest;
            let prefix: Vec<u8> = flags
                .args
                .get(1)
                .map(|s| os_bytes(s))
                .unwrap_or_default();
            let limit: usize = match flags.args.get(2) {
                Some(v) => match os_text(v, "dump limit").parse() {
                    Ok(n) => n,
                    Err(_) => usage_err(format!(
                        "dump limit must be a non-negative integer, got {:?}",
                        String::from_utf8_lossy(&os_bytes(v))
                    )),
                },
                None => 200,
            };
            let m = match read_manifest(&flags.dir, enc_cfg.as_deref()) {
                Ok(m) => m,
                Err(e) => fatal_err(e),
            };
            let mut per_kind = [0usize; 4];
            let mut printed = 0usize;
            let mut pref_total = 0usize;
            let mut problems = 0usize;
            for (li, level) in m.levels.iter().enumerate() {
                for name in level {
                    let path = flags.dir.join(name);
                    let r = match faze::sst::Reader::open(&path, enc_cfg.as_deref(), 0) {
                        Ok(r) => r,
                        Err(e) => {
                            println!("open {} err {}", name, e);
                            problems += 1;
                            continue;
                        }
                    };
                    let mut it = r.iter_uncached();
                    let mut fcnt = [0usize; 4];
                    while it.next_with(&r) {
                        let e = it.entry();
                        let k = e.kind as usize & 3;
                        fcnt[k] += 1;
                        per_kind[k] += 1;
                        if e.key.starts_with(&prefix) {
                            pref_total += 1;
                            if printed < limit {
                                println!(
                                    "L{} {} k={} kind={} seq={} wt={} vlen={}",
                                    li,
                                    name,
                                    String::from_utf8_lossy(&e.key),
                                    e.kind,
                                    e.seq,
                                    e.write_time,
                                    e.value.len()
                                );
                                printed += 1;
                            }
                        }
                    }
                    if let Some(e) = it.take_err() {
                        println!("dump: {} iterator error: {}", name, e);
                        problems += 1;
                    }
                    println!("file {} kinds p={} t={} v={}", name, fcnt[1], fcnt[2], fcnt[3]);
                }
            }
            println!(
                "dump: prefix_entries={} printed={} kinds p={} t={} v={}",
                pref_total, printed, per_kind[1], per_kind[2], per_kind[3]
            );
            if problems > 0 {
                println!("dump: FAILED problems={}", problems);
                let _ = d.close();
                process::exit(1);
            }
        }
        "put" => {
            let key = os_bytes(&flags.args[1]);
            let value = os_bytes(&flags.args[2]);
            if let Err(e) = d.put(&key, &value) {
                fatal_err(e);
            }
            if flags.json_out {
                emit(&json!({ "ok": true, "key": enc_bytes(&key) }));
            } else {
                println!("ok {}", String::from_utf8_lossy(&key));
            }
        }
        "get" => {
            let key = os_bytes(&flags.args[1]);
            match d.get(&key) {
                Ok(v) => {
                    if flags.json_out {
                        emit(&json!({
                            "found": true,
                            "key": enc_bytes(&key),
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
                            "key": enc_bytes(&key),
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
            let key = os_bytes(&flags.args[1]);
            if let Err(e) = d.delete(&key) {
                fatal_err(e);
            }
            if flags.json_out {
                emit(&json!({ "ok": true, "key": enc_bytes(&key) }));
            } else {
                println!("deleted {}", String::from_utf8_lossy(&key));
            }
        }
        "scan" => {
            let start = os_bytes(&flags.args[1]);
            let end = os_bytes(&flags.args[2]);
            let ents = match d.scan(Some(&start), Some(&end)) {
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
                    "flush_failures": st.flush_failures,
                    "compaction_failures": st.compaction_failures,
                    "last_flush_error": st.last_flush_error,
                    "last_compaction_error": st.last_compaction_error,
                }));
            } else {
                print!("{}", st);
            }
        }
        "backup" => {
            let dst = PathBuf::from(&flags.args[1]);
            let start = Instant::now();
            if let Err(e) = d.backup(&dst) {
                fatal_err(e);
            }
            println!(
                "backup written to {} in {}",
                dst.display(),
                fmt_duration_ms(start.elapsed())
            );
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
            let n: usize = match os_text(&flags.args[1], "bench count").parse() {
                Ok(v) if v >= 1 => v,
                _ => usage_err(format!(
                    "bench count must be a positive integer, got {:?}",
                    String::from_utf8_lossy(&os_bytes(&flags.args[1]))
                )),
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
