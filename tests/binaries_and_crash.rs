use std::fs::{self, OpenOptions};
use std::io::{BufRead, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream};
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use faze::{Options, DB};
use serde_json::{json, Value};
use tempfile::TempDir;

fn bin_path(name: &str) -> PathBuf {
    let exe = std::env::current_exe().unwrap();
    let dir = exe.parent().unwrap().parent().unwrap();
    let p = dir.join(name);
    if p.exists() {
        return p;
    }
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("target/debug")
        .join(name)
}

#[test]
fn test_faze_cli_end_to_end() {
    let cli = bin_path("faze");
    let dir = TempDir::new().unwrap();
    let bk = TempDir::new().unwrap();
    let rst = TempDir::new().unwrap();

    let run = |args: &[&str]| {
        Command::new(&cli)
            .args(["--dir"])
            .arg(dir.path())
            .args(args)
            .output()
            .unwrap()
    };

    let put = run(&["-json", "put", "alpha", "one"]);
    assert!(put.status.success(), "{:?}", put);
    let pv: Value = serde_json::from_slice(&put.stdout).unwrap();
    assert_eq!(pv["ok"], true);

    let get = run(&["-json", "get", "alpha"]);
    assert!(get.status.success());
    let gv: Value = serde_json::from_slice(&get.stdout).unwrap();
    assert_eq!(gv["found"], true);
    assert_eq!(gv["value"]["v"], "one");

    let miss = run(&["-json", "get", "absent"]);
    assert_eq!(miss.status.code(), Some(1));
    let mv: Value = serde_json::from_slice(&miss.stdout).unwrap();
    assert_eq!(mv["found"], false);

    let scan = run(&["-json", "scan", "a", "z"]);
    assert!(scan.status.success());
    let sv: Value = serde_json::from_slice(&scan.stdout).unwrap();
    assert_eq!(sv["count"], 1);

    let st = run(&["-json", "stats"]);
    assert!(st.status.success());
    let stv: Value = serde_json::from_slice(&st.stdout).unwrap();
    assert!(stv["visible_seq"].as_u64().unwrap() >= 1);

    assert!(run(&["compact", "--full"]).status.success());
    assert!(run(&["verify"]).status.success());

    assert!(run(&["backup", bk.path().to_str().unwrap()])
        .status
        .success());
    let r_out = Command::new(&cli)
        .args([
            "restore",
            bk.path().to_str().unwrap(),
            rst.path().to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(r_out.status.success());

    assert!(run(&["-json", "delete", "alpha"]).status.success());
    assert_eq!(run(&["get", "alpha"]).status.code(), Some(1));

    // Invalid profile must fail exit 2
    let bad_prof = Command::new(&cli)
        .args(["--dir"])
        .arg(dir.path())
        .args(["--profile", "nope", "stats"])
        .output()
        .unwrap();
    assert_eq!(bad_prof.status.code(), Some(2));
}

#[test]
fn test_faze_mcp_stdio_protocol() {
    let mcp = bin_path("faze-mcp");
    let dir = TempDir::new().unwrap();

    let mut child = Command::new(&mcp)
        .args(["--dir"])
        .arg(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();

    let mut stdin = BufWriter::new(child.stdin.take().unwrap());
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let mut rpc = |req: Value| -> Value {
        writeln!(stdin, "{}", req).unwrap();
        stdin.flush().unwrap();
        let mut line = String::new();
        stdout.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    };

    let init = rpc(json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": { "protocolVersion": "2024-11-05" }
    }));
    assert_eq!(init["result"]["serverInfo"]["name"], "faze");

    let list = rpc(json!({ "jsonrpc": "2.0", "id": 2, "method": "tools/list" }));
    let tools = list["result"]["tools"].as_array().unwrap();
    assert!(tools.len() >= 8);

    // Put + Get (string & binary base64)
    let p = rpc(json!({
        "jsonrpc": "2.0", "id": 3, "method": "tools/call",
        "params": { "name": "put", "arguments": { "key": "k1", "value": { "b64": "AP+AAQ==" } } }
    }));
    assert!(p["result"]["isError"].is_null());

    let g = rpc(json!({
        "jsonrpc": "2.0", "id": 4, "method": "tools/call",
        "params": { "name": "get", "arguments": { "key": "k1" } }
    }));
    let txt: Value =
        serde_json::from_str(g["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(txt["found"], true);
    assert_eq!(txt["value"]["v_b64"], "AP+AAQ==");

    // Typed insert + query
    let schema = json!({
        "table": "items",
        "fields": [
            { "name": "id", "type": "uint64", "in_key": true },
            { "name": "name", "type": "string", "in_key": false }
        ]
    });
    let ins = rpc(json!({
        "jsonrpc": "2.0", "id": 5, "method": "tools/call",
        "params": {
            "name": "insert",
            "arguments": {
                "schema": schema,
                "rows": [ { "id": 1, "name": "one" }, { "id": 2, "name": "two" } ]
            }
        }
    }));
    assert!(ins["result"]["isError"].is_null());

    let qry = rpc(json!({
        "jsonrpc": "2.0", "id": 6, "method": "tools/call",
        "params": {
            "name": "query",
            "arguments": {
                "schema": schema,
                "predicates": [{ "field": "id", "op": "ge", "value": 2 }]
            }
        }
    }));
    let qtxt: Value =
        serde_json::from_str(qry["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(qtxt["count"], 1);
    assert_eq!(qtxt["rows"][0]["name"], "two");

    // Verify fails while lazy store holds lock? Wait: verify runs offline inside process cleanly!
    let ver = rpc(json!({
        "jsonrpc": "2.0", "id": 7, "method": "tools/call",
        "params": { "name": "verify", "arguments": {} }
    }));
    let vtxt: Value =
        serde_json::from_str(ver["result"]["content"][0]["text"].as_str().unwrap()).unwrap();
    assert_eq!(vtxt["ok"], true);

    drop(stdin);
    let st = child.wait().unwrap();
    assert!(st.success());
}

#[test]
fn test_faze_server_subprocess_sigterm_and_persistence() {
    let srv_bin = bin_path("faze-server");
    let dir = TempDir::new().unwrap();

    // Find free port briefly
    let port = {
        let l = TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().port()
    };
    let addr = format!("127.0.0.1:{}", port);

    let spawn_srv = |addr_s: &str| -> (Child, String) {
        let mut c = Command::new(&srv_bin)
            .args(["--dir"])
            .arg(dir.path())
            .args(["--addr", addr_s])
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let mut br = BufReader::new(c.stdout.take().unwrap());
        let mut line = String::new();
        br.read_line(&mut line).unwrap();
        assert!(line.starts_with("listening on "), "unexpected: {}", line);
        (c, line)
    };

    let (mut c1, _) = spawn_srv(&addr);

    // Cross-process LOCK contention test while c1 is running!
    let lock_res = DB::open(Options {
        dir: dir.path().to_path_buf(),
        ..Default::default()
    });
    assert!(
        matches!(lock_res, Err(faze::FazeError::Locked(_))),
        "expected Locked across processes"
    );

    // Connect over TCP and SET a key
    {
        let mut s = TcpStream::connect(&addr).unwrap();
        s.write_all(b"*3\r\n$3\r\nSET\r\n$7\r\npersist\r\n$5\r\nhello\r\n")
            .unwrap();
        s.flush().unwrap();
        let mut r = BufReader::new(s);
        let mut resp = String::new();
        r.read_line(&mut resp).unwrap();
        assert_eq!(resp, "+OK\r\n");
    }

    // Send SIGTERM for clean shutdown
    unsafe {
        libc::kill(c1.id() as libc::pid_t, libc::SIGTERM);
    }
    let st1 = c1.wait().unwrap();
    assert!(st1.success(), "server exited non-zero on SIGTERM: {:?}", st1);

    // Restart and read back
    let (mut c2, _) = spawn_srv(&addr);
    {
        let mut s = TcpStream::connect(&addr).unwrap();
        s.write_all(b"*2\r\n$3\r\nGET\r\n$7\r\npersist\r\n").unwrap();
        s.flush().unwrap();
        let mut r = BufReader::new(s);
        let mut l1 = String::new();
        let mut l2 = String::new();
        r.read_line(&mut l1).unwrap();
        r.read_line(&mut l2).unwrap();
        assert_eq!(l1, "$5\r\n");
        assert_eq!(l2, "hello\r\n");
    }
    unsafe {
        libc::kill(c2.id() as libc::pid_t, libc::SIGTERM);
    }
    assert!(c2.wait().unwrap().success());
}

// ---------- Real SIGKILL crash-recovery harness ----------

#[test]
fn test_sigkill_crash_recovery_harness() {
    if std::env::var("FAZE_RUST_CRASH_CHILD").ok().as_deref() == Some("1") {
        let spec = std::env::var("FAZE_RUST_CRASH_SPEC").unwrap();
        let parts: Vec<&str> = spec.split('|').collect();
        let db_dir = PathBuf::from(parts[0]);
        let intent_path = PathBuf::from(parts[1]);
        let done_path = PathBuf::from(parts[2]);
        let key_span: usize = parts[3].parse().unwrap();

        let d = DB::open(Options {
            dir: db_dir,
            ..Default::default()
        })
        .unwrap();
        let mut intent = OpenOptions::new()
            .create(true)
            .append(true)
            .open(intent_path)
            .unwrap();
        let mut done = OpenOptions::new()
            .create(true)
            .append(true)
            .open(done_path)
            .unwrap();

        for i in 0..1_000_000usize {
            let key = format!("k{:06}", i % key_span);
            let val = format!("v{:010}", i);
            writeln!(intent, "{} {} {}", i, key, val).unwrap();
            intent.sync_all().unwrap();
            d.put(key.as_bytes(), val.as_bytes()).unwrap();
            writeln!(done, "{}", i).unwrap();
            done.sync_all().unwrap();
        }
        return;
    }

    let exe = std::env::current_exe().unwrap();
    let trials = [
        (Duration::from_millis(120), 7usize),
        (Duration::from_millis(250), 7usize),
        (Duration::from_millis(350), 31usize),
    ];

    for (delay, key_span) in trials {
        let base = TempDir::new().unwrap();
        let db_dir = base.path().join("data");
        let intent_path = base.path().join("intent.log");
        let done_path = base.path().join("done.log");

        let spec = format!(
            "{}|{}|{}|{}",
            db_dir.display(),
            intent_path.display(),
            done_path.display(),
            key_span
        );
        let mut cmd = Command::new(&exe);
        cmd.arg("--exact")
            .arg("test_sigkill_crash_recovery_harness")
            .arg("--nocapture")
            .env("FAZE_RUST_CRASH_CHILD", "1")
            .env("FAZE_RUST_CRASH_SPEC", spec);
        // Put child in its own process group cleanly
        unsafe {
            cmd.pre_exec(|| {
                libc::setpgid(0, 0);
                Ok(())
            });
        }
        let mut child = cmd.spawn().unwrap();
        std::thread::sleep(delay);
        let _ = child.kill(); // SIGKILL!
        let _ = child.wait();

        let read_complete_lines = |p: &std::path::Path| -> Vec<String> {
            let Ok(raw) = fs::read_to_string(p) else {
                return Vec::new();
            };
            let s = match raw.rfind('\n') {
                Some(idx) => &raw[..idx],
                None => return Vec::new(),
            };
            s.lines().map(|l| l.to_string()).collect()
        };

        let mut ops: Vec<(usize, String)> = Vec::new();
        for line in read_complete_lines(&intent_path) {
            let mut it = line.splitn(3, ' ');
            let _idx = it.next().unwrap();
            let k = it.next().unwrap();
            let v = it.next().unwrap();
            let k_idx: usize = k[1..].parse().unwrap();
            ops.push((k_idx, v.to_string()));
        }
        let max_done: isize = read_complete_lines(&done_path)
            .into_iter()
            .filter_map(|l| l.trim().parse::<isize>().ok())
            .max()
            .unwrap_or(-1);

        assert!(
            !ops.is_empty() && max_done >= 0,
            "child made insufficient progress in {:?}: ops={} done={}",
            delay,
            ops.len(),
            max_done + 1
        );
        assert!((max_done as usize) < ops.len());

        let d = DB::open(Options {
            dir: db_dir,
            ..Default::default()
        })
        .unwrap();

        let mut observed: Vec<Option<String>> = vec![None; key_span];
        for k in 0..key_span {
            let key = format!("k{:06}", k);
            match d.get(key.as_bytes()) {
                Ok(v) => observed[k] = Some(String::from_utf8(v).unwrap()),
                Err(faze::FazeError::NotFound) => observed[k] = None,
                Err(e) => panic!("unexpected err on {}: {}", key, e),
            }
        }
        d.close().unwrap();

        let mut state: Vec<Option<String>> = vec![None; key_span];
        let mut matched = false;
        let min_p = (max_done as usize) + 1;
        for p in 0..=ops.len() {
            if p >= min_p && state == observed {
                matched = true;
                break;
            }
            if p == ops.len() {
                break;
            }
            let (k_idx, ref v) = ops[p];
            state[k_idx] = Some(v.clone());
        }
        assert!(
            matched,
            "recovered state did not match any intent-log prefix covering max_done={} (ops={})",
            max_done,
            ops.len()
        );
        let _ = Instant::now();
    }
}
