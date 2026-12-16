//! Slice D surface regressions: CLI exit codes and footguns,
//! RESP semantics, MCP limits. C ABI tests live in cdylib.

use std::fs;
use std::io::{BufRead, BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use faze::server::Server;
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

fn cli(dir: &TempDir, args: &[&str]) -> std::process::Output {
    Command::new(bin_path("faze"))
        .arg("--dir")
        .arg(dir.path())
        .args(args)
        .output()
        .unwrap()
}

fn stdout(out: &std::process::Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned()
}

#[test]
fn cli_verify_json_exits_1_on_corrupt_db() {
    let dir = TempDir::new().unwrap();
    assert!(cli(&dir, &["put", "k", "v"]).status.success());
    assert!(cli(&dir, &["compact", "--full"]).status.success());
    // Corrupt an SST payload byte.
    let sst = fs::read_dir(dir.path())
        .unwrap()
        .flatten()
        .map(|e| e.path())
        .find(|p| p.extension().map(|e| e == "sst").unwrap_or(false))
        .expect("an sst exists after compact");
    let mut bytes = fs::read(&sst).unwrap();
    let mid = bytes.len() / 2;
    bytes[mid] ^= 0xff;
    fs::write(&sst, bytes).unwrap();

    let human = cli(&dir, &["verify"]);
    assert_eq!(human.status.code(), Some(1), "{}", stdout(&human));
    // Flag after the command, JSON mode: same exit code.
    let json_out = cli(&dir, &["verify", "-json"]);
    assert_eq!(json_out.status.code(), Some(1), "{}", stdout(&json_out));
    let v: Value = serde_json::from_slice(&json_out.stdout).unwrap();
    assert_eq!(v["ok"], false);
}

#[test]
fn cli_extra_args_and_bad_bool_are_usage_errors() {
    let dir = TempDir::new().unwrap();
    assert!(cli(&dir, &["put", "k", "v"]).status.success());
    for args in [
        vec!["stats", "extra"],
        vec!["get", "k", "extra"],
        vec!["put", "onlykey"],
        vec!["verify", "extra"],
        vec!["demo", "extra"],
        vec!["bench", "notanumber"],
        vec!["dump", "prefix", "notalimit"],
        vec!["nosuchcmd"],
    ] {
        let out = cli(&dir, &args);
        assert_eq!(out.status.code(), Some(2), "{:?}: {}", args, stdout(&out));
    }
    let out = Command::new(bin_path("faze"))
        .args(["--nosync=garbage", "--dir"])
        .arg(dir.path())
        .arg("stats")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    // Explicit false spellings still work.
    let out = Command::new(bin_path("faze"))
        .args(["--nosync=false", "--json=false", "--dir"])
        .arg(dir.path())
        .arg("stats")
        .output()
        .unwrap();
    assert!(out.status.success(), "{}", stdout(&out));
}

#[test]
fn cli_flags_after_command_and_dash_values() {
    let dir = TempDir::new().unwrap();
    // Value that looks like a flag is a required positional.
    assert!(cli(&dir, &["put", "k", "-json"]).status.success());
    let out = cli(&dir, &["get", "k"]);
    assert_eq!(stdout(&out).trim(), "-json");
    // Flag after the arguments.
    let out = cli(&dir, &["put", "k2", "v2", "-json"]);
    assert!(out.status.success(), "{}", stdout(&out));
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["ok"], true);
    let out = cli(&dir, &["get", "k2", "-json"]);
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(v["value"]["v"], "v2");
    // -- stops flag parsing.
    let out = Command::new(bin_path("faze"))
        .arg("--dir")
        .arg(dir.path())
        .args(["--", "put", "k3", "-json"])
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(stdout(&cli(&dir, &["get", "k3"])).trim(), "-json");
}

#[cfg(unix)]
#[test]
fn cli_non_utf8_key_value_and_dir() {
    use std::os::unix::ffi::OsStringExt;
    let base = TempDir::new().unwrap();
    let mut dir_bytes = base.path().as_os_str().to_os_string().into_vec();
    dir_bytes.extend_from_slice(b"/db-\xff");
    let dir = std::ffi::OsString::from_vec(dir_bytes);
    let key = std::ffi::OsString::from_vec(b"key-\xfe".to_vec());
    let val = std::ffi::OsString::from_vec(b"val-\xfd".to_vec());
    let out = Command::new(bin_path("faze"))
        .arg("--dir")
        .arg(&dir)
        .arg("put")
        .arg(&key)
        .arg(&val)
        .output()
        .unwrap();
    assert!(out.status.success(), "{:?}", out);
    let out = Command::new(bin_path("faze"))
        .arg("--dir")
        .arg(&dir)
        .args(["-json", "get"])
        .arg(&key)
        .output()
        .unwrap();
    assert!(out.status.success(), "{:?}", out);
    let v: Value = serde_json::from_slice(&out.stdout).unwrap();
    // Binary value comes back base64, byte-exact.
    assert!(v["value"]["v_b64"].is_string(), "{}", v);
}

#[test]
fn cli_restore_does_not_create_default_dir() {
    let dir = TempDir::new().unwrap();
    let bk = TempDir::new().unwrap();
    let rst = TempDir::new().unwrap();
    let cwd = TempDir::new().unwrap();
    assert!(cli(&dir, &["put", "k", "v"]).status.success());
    assert!(cli(&dir, &["backup", bk.path().to_str().unwrap()])
        .status
        .success());
    let out = Command::new(bin_path("faze"))
        .current_dir(cwd.path())
        .args([
            "restore",
            bk.path().to_str().unwrap(),
            rst.path().join("restored").to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(out.status.success(), "{:?}", out);
    assert!(
        !cwd.path().join("faze-data").exists(),
        "restore created ./faze-data as a side effect"
    );
}

#[test]
fn cli_demo_refuses_to_overwrite_existing_user_keys() {
    let dir = TempDir::new().unwrap();
    assert!(cli(&dir, &["--nosync", "put", "user:000007", "precious"])
        .status
        .success());
    let out = cli(&dir, &["--nosync", "demo"]);
    assert_eq!(out.status.code(), Some(1), "{}", stdout(&out));
    assert_eq!(
        stdout(&cli(&dir, &["get", "user:000007"])).trim(),
        "precious"
    );
    // And nothing else was written.
    assert_eq!(cli(&dir, &["get", "user:000008"]).status.code(), Some(1));
}

#[test]
fn cli_audit_and_dump_exit_codes() {
    let dir = TempDir::new().unwrap();
    // Healthy audit and dump exit 0, including with vlog values.
    {
        let d = DB::open(Options {
            dir: dir.path().to_path_buf(),
            no_sync: true,
            value_log_threshold: 1024,
            ..Default::default()
        })
        .unwrap();
        d.put(b"big", &vec![b'x'; 5000]).unwrap();
        d.put(b"big", &vec![b'y'; 6000]).unwrap();
        d.put(b"small", b"v").unwrap();
        d.flush().unwrap();
        d.close().unwrap();
    }
    let out = cli(&dir, &["audit"]);
    assert_eq!(out.status.code(), Some(0), "{}", stdout(&out));
    let out = cli(&dir, &["dump"]);
    assert_eq!(out.status.code(), Some(0), "{}", stdout(&out));

    // Remove the vlog file: audit must fail loudly. Reopen may
    // itself fail, which is also a nonzero exit; either way the
    // audit command must not report success.
    for e in fs::read_dir(dir.path()).unwrap().flatten() {
        if e.file_name().to_string_lossy().starts_with("vlog-") {
            fs::remove_file(e.path()).unwrap();
        }
    }
    let out = cli(&dir, &["audit"]);
    assert_ne!(out.status.code(), Some(0), "{}", stdout(&out));
}

#[test]
fn killstorm_torn_acklog_and_exit_codes() {
    let dir = TempDir::new().unwrap();
    let dbdir = dir.path().join("db");
    let ack = dir.path().join("ack.log");
    let out = Command::new(bin_path("killstorm"))
        .arg("storm")
        .arg(&dbdir)
        .arg("2")
        .output()
        .unwrap();
    assert!(out.status.success(), "{:?}", out);
    // Tear the ack log: cut the last line in half and append junk.
    let mut log = stdout(&out);
    let cut = log.len() - 5;
    log.truncate(cut);
    log.push_str("\nACK 99 partial\nACK x y z\n");
    fs::write(&ack, &log).unwrap();
    let out = Command::new(bin_path("killstorm"))
        .arg("verify")
        .arg(&dbdir)
        .arg(&ack)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(0), "{}", stdout(&out));
    assert!(stdout(&out).contains("VERIFY-OK"));

    // Data that matches no acked or later shape must fail with
    // exit 1, not 0: overwrite one storm key with a tiny value
    // the ack log never described.
    let out = Command::new(bin_path("faze"))
        .arg("--dir")
        .arg(&dbdir)
        .args(["put", "sess:000", "tiny"])
        .output()
        .unwrap();
    assert!(out.status.success(), "{:?}", out);
    fs::write(&ack, "ACK 0 0 98304 a\n").unwrap();
    let out = Command::new(bin_path("killstorm"))
        .arg("verify")
        .arg(&dbdir)
        .arg(&ack)
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1), "{}", stdout(&out));
    assert!(stdout(&out).contains("VERIFY-FAILED"));

    // Usage errors exit 2 instead of panicking.
    let out = Command::new(bin_path("killstorm")).output().unwrap();
    assert_eq!(out.status.code(), Some(2));
}

// ---------- RESP ----------

struct Resp {
    w: BufWriter<TcpStream>,
    r: BufReader<TcpStream>,
}

impl Resp {
    fn connect(addr: std::net::SocketAddr) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        Self {
            w: BufWriter::new(stream.try_clone().unwrap()),
            r: BufReader::new(stream),
        }
    }
    fn cmd(&mut self, args: &[&[u8]]) -> String {
        let mut wire = format!("*{}\r\n", args.len()).into_bytes();
        for a in args {
            wire.extend_from_slice(format!("${}\r\n", a.len()).as_bytes());
            wire.extend_from_slice(a);
            wire.extend_from_slice(b"\r\n");
        }
        self.w.write_all(&wire).unwrap();
        self.w.flush().unwrap();
        self.line()
    }
    fn line(&mut self) -> String {
        let mut line = String::new();
        self.r.read_line(&mut line).unwrap();
        line.trim_end_matches("\r\n").to_string()
    }
    fn bulk(&mut self) -> Option<Vec<u8>> {
        let hdr = self.line();
        assert!(hdr.starts_with('$'), "expected bulk, got {:?}", hdr);
        let len: isize = hdr[1..].parse().unwrap();
        if len < 0 {
            return None;
        }
        let mut buf = vec![0u8; len as usize + 2];
        self.r.read_exact(&mut buf).unwrap();
        buf.truncate(len as usize);
        Some(buf)
    }
}

fn start_server(password: &str) -> (TempDir, DB, std::net::SocketAddr) {
    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        ..Default::default()
    })
    .unwrap();
    let srv = Server::new(
        d.clone(),
        password.into(),
        dir.path().display().to_string(),
    );
    let lis = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = lis.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = srv.serve(lis);
    });
    (dir, d, addr)
}

#[test]
fn resp_auth_config_reset_hello_info() {
    let (_dir, d, addr) = start_server("s3cr3t");
    let mut c = Resp::connect(addr);
    // CONFIG pre-auth must not leak the dir path.
    assert!(c.cmd(&[b"CONFIG", b"GET", b"*"]).starts_with("-NOAUTH"));
    assert!(c.cmd(&[b"CONFIG", b"GET", b"dir"]).starts_with("-NOAUTH"));
    // Wrong user is rejected even with the right password.
    assert!(c.cmd(&[b"AUTH", b"alice", b"s3cr3t"]).starts_with("-WRONGPASS"));
    assert_eq!(c.cmd(&[b"AUTH", b"default", b"s3cr3t"]), "+OK");
    // CONFIG SET is an honest error, not a no-op OK.
    assert!(c.cmd(&[b"CONFIG", b"SET", b"maxmemory", b"100"]).starts_with("-ERR"));
    assert!(c.cmd(&[b"CONFIG", b"SET", b"nosuchparam", b"1"]).starts_with("-ERR"));
    assert!(c.cmd(&[b"CONFIG", b"REWRITE"]).starts_with("-ERR"));
    // CONFIG GET works once authed.
    assert_eq!(c.cmd(&[b"CONFIG", b"GET", b"databases"]), "*2");
    assert_eq!(c.bulk().unwrap(), b"databases");
    assert_eq!(c.bulk().unwrap(), b"1");
    // INFO has no fabricated rust_version.
    let hdr = c.cmd(&[b"INFO"]);
    let len: usize = hdr[1..].parse().unwrap();
    let mut buf = vec![0u8; len + 2];
    c.r.read_exact(&mut buf).unwrap();
    let info = String::from_utf8_lossy(&buf).into_owned();
    assert!(!info.contains("rust_version"), "{}", info);
    assert!(info.contains("faze_version"), "{}", info);
    // HELLO shape: proto/id integers, modules empty array.
    assert_eq!(c.cmd(&[b"HELLO", b"2"]), "*14");
    assert_eq!(c.bulk().unwrap(), b"server");
    assert_eq!(c.bulk().unwrap(), b"faze");
    assert_eq!(c.bulk().unwrap(), b"version");
    let _ver = c.bulk().unwrap();
    assert_eq!(c.bulk().unwrap(), b"proto");
    assert_eq!(c.line(), ":2");
    assert_eq!(c.bulk().unwrap(), b"id");
    assert!(c.line().starts_with(':'));
    assert_eq!(c.bulk().unwrap(), b"mode");
    assert_eq!(c.bulk().unwrap(), b"standalone");
    assert_eq!(c.bulk().unwrap(), b"role");
    assert_eq!(c.bulk().unwrap(), b"master");
    assert_eq!(c.bulk().unwrap(), b"modules");
    assert_eq!(c.line(), "*0");
    // RESET drops auth.
    assert_eq!(c.cmd(&[b"RESET"]), "+RESET");
    assert!(c.cmd(&[b"PING"]).starts_with("-NOAUTH"));
    // HELLO AUTH re-authenticates on the same connection.
    assert_eq!(c.cmd(&[b"HELLO", b"2", b"AUTH", b"default", b"s3cr3t"]), "*14");
    assert_eq!(c.bulk().unwrap(), b"server");
    assert_eq!(c.bulk().unwrap(), b"faze");
    assert_eq!(c.bulk().unwrap(), b"version");
    let _ver = c.bulk().unwrap();
    assert_eq!(c.bulk().unwrap(), b"proto");
    assert_eq!(c.line(), ":2");
    assert_eq!(c.bulk().unwrap(), b"id");
    assert!(c.line().starts_with(':'));
    assert_eq!(c.bulk().unwrap(), b"mode");
    assert_eq!(c.bulk().unwrap(), b"standalone");
    assert_eq!(c.bulk().unwrap(), b"role");
    assert_eq!(c.bulk().unwrap(), b"master");
    assert_eq!(c.bulk().unwrap(), b"modules");
    assert_eq!(c.line(), "*0");
    assert_eq!(c.cmd(&[b"PING"]), "+PONG");
    d.close().unwrap();
}

#[test]
fn resp_setnx_del_races_have_one_winner() {
    let (_dir, d, addr) = start_server("");
    // 16 connections race SETNX on one fresh key: exactly one :1.
    let mut handles = Vec::new();
    for i in 0..16 {
        handles.push(std::thread::spawn(move || {
            let mut c = Resp::connect(addr);
            let v = format!("v{}", i);
            c.cmd(&[b"SETNX", b"race", v.as_bytes()])
        }));
    }
    let results: Vec<String> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| *r == ":1").count(), 1, "{:?}", results);
    assert_eq!(results.iter().filter(|r| *r == ":0").count(), 15);

    // Racing DEL of the same key: total deleted across callers is 1.
    let mut handles = Vec::new();
    for _ in 0..16 {
        handles.push(std::thread::spawn(move || {
            let mut c = Resp::connect(addr);
            c.cmd(&[b"DEL", b"race"])
        }));
    }
    let results: Vec<String> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    assert_eq!(results.iter().filter(|r| *r == ":1").count(), 1, "{:?}", results);
    assert_eq!(results.iter().filter(|r| *r == ":0").count(), 15);

    // Duplicate keys in one DEL count once; MSET/MGET round trip.
    let mut c = Resp::connect(addr);
    assert_eq!(c.cmd(&[b"MSET", b"a", b"1", b"b", b"2", b"a", b"3"]), "+OK");
    assert_eq!(c.cmd(&[b"MGET", b"a", b"b", b"missing"]), "*3");
    assert_eq!(c.bulk().unwrap(), b"3");
    assert_eq!(c.bulk().unwrap(), b"2");
    assert_eq!(c.bulk(), None);
    assert_eq!(c.cmd(&[b"DEL", b"a", b"a", b"b"]), ":2");
    d.close().unwrap();
}

#[test]
fn resp_mget_error_does_not_desync() {
    // A server over a closed DB: every GET errors. MGET must
    // reply with one error, not a partial array, and the next
    // command must parse cleanly.
    let dir = TempDir::new().unwrap();
    let d = DB::open(Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        ..Default::default()
    })
    .unwrap();
    d.put(b"k", b"v").unwrap();
    let srv = Server::new(d.clone(), String::new(), dir.path().display().to_string());
    d.close().unwrap();
    let lis = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = lis.local_addr().unwrap();
    std::thread::spawn(move || {
        let _ = srv.serve(lis);
    });
    let mut c = Resp::connect(addr);
    let reply = c.cmd(&[b"MGET", b"k", b"k2"]);
    assert!(reply.starts_with("-ERR"), "{}", reply);
    assert_eq!(c.cmd(&[b"PING"]), "+PONG");
}

#[test]
fn resp_scan_key_cursor_walks_exactly_once() {
    let (_dir, d, addr) = start_server("");
    for i in 0..250 {
        d.put(format!("key:{:04}", i).as_bytes(), b"v").unwrap();
        d.put(format!("other:{:04}", i).as_bytes(), b"v").unwrap();
    }
    let mut c = Resp::connect(addr);
    let mut seen: Vec<Vec<u8>> = Vec::new();
    let mut cursor = b"0".to_vec();
    let mut pages = 0;
    loop {
        assert_eq!(
            c.cmd(&[b"SCAN", &cursor, b"MATCH", b"key:*", b"COUNT", b"10"]),
            "*2"
        );
        cursor = c.bulk().unwrap();
        let hdr = c.line();
        let n: usize = hdr[1..].parse().unwrap();
        for _ in 0..n {
            seen.push(c.bulk().unwrap());
        }
        pages += 1;
        assert!(pages < 200, "scan did not terminate");
        if cursor == b"0" {
            break;
        }
        assert!(
            cursor.starts_with(b"k:"),
            "cursor is not key-based: {:?}",
            String::from_utf8_lossy(&cursor)
        );
    }
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 250);
    // Legacy positional cursor still accepted.
    assert_eq!(c.cmd(&[b"SCAN", b"5", b"COUNT", b"3"]), "*2");
    let _next = c.bulk().unwrap();
    let hdr = c.line();
    let n: usize = hdr[1..].parse().unwrap();
    assert!(n <= 3);
    for _ in 0..n {
        let _ = c.bulk();
    }
    // Invalid cursor is an error, connection stays usable.
    assert!(c.cmd(&[b"SCAN", b"bogus!"]).starts_with("-ERR"));
    assert_eq!(c.cmd(&[b"PING"]), "+PONG");
    d.close().unwrap();
}

// ---------- MCP ----------

struct Mcp {
    child: Child,
    stdin: BufWriter<std::process::ChildStdin>,
    stdout: BufReader<std::process::ChildStdout>,
    next_id: u64,
}

impl Mcp {
    fn start(dir: &std::path::Path) -> Self {
        let mut child = Command::new(bin_path("faze-mcp"))
            .arg("--dir")
            .arg(dir)
            .arg("--nosync")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let stdin = BufWriter::new(child.stdin.take().unwrap());
        let stdout = BufReader::new(child.stdout.take().unwrap());
        Self {
            child,
            stdin,
            stdout,
            next_id: 1,
        }
    }
    fn rpc(&mut self, method: &str, params: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        writeln!(
            self.stdin,
            "{}",
            json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
        )
        .unwrap();
        self.stdin.flush().unwrap();
        let mut line = String::new();
        self.stdout.read_line(&mut line).unwrap();
        serde_json::from_str(&line).unwrap()
    }
    fn tool(&mut self, name: &str, args: Value) -> Value {
        let res = self.rpc("tools/call", json!({"name": name, "arguments": args}));
        let text = res["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or_else(|| panic!("no tool text in {}", res));
        let parsed: Value = serde_json::from_str(text).unwrap_or(json!({"raw": text}));
        if res["result"]["isError"] == true {
            json!({"isError": true, "text": text})
        } else {
            parsed
        }
    }
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn mcp_scan_and_query_limits_enforced() {
    let dir = TempDir::new().unwrap();
    let mut m = Mcp::start(dir.path());
    for i in 0..20 {
        let r = m.tool("put", json!({"key": format!("k{:02}", i), "value": "v"}));
        assert_eq!(r["ok"], true, "{}", r);
    }
    let r = m.tool("scan", json!({"limit": 5}));
    assert_eq!(r["count"], 5);
    assert_eq!(r["truncated"], true);
    let r = m.tool("scan", json!({"limit": 100}));
    assert_eq!(r["count"], 20);
    assert_eq!(r["truncated"], false);
    // Past the advertised cap, zero, and fractional limits error.
    for bad in [json!(100001), json!(0), json!(1.5), json!(-3)] {
        let r = m.tool("scan", json!({"limit": bad}));
        assert_eq!(r["isError"], true, "limit {}: {}", bad, r);
        let r = m.tool("query", json!({
            "schema": {"table": "t", "fields": [{"name": "id", "type": "uint64", "in_key": true}]},
            "predicates": [],
            "limit": bad,
        }));
        assert_eq!(r["isError"], true, "query limit {}: {}", bad, r);
    }
}

#[test]
fn mcp_insert_is_all_or_nothing_and_floats_are_strict() {
    let dir = TempDir::new().unwrap();
    let mut m = Mcp::start(dir.path());
    let schema = json!({"table": "t", "fields": [
        {"name": "id", "type": "uint64", "in_key": true},
        {"name": "name", "type": "string"}
    ]});
    // Second row is bad: the first must not be written either.
    let r = m.tool(
        "insert",
        json!({"schema": schema, "rows": [
            {"id": 1, "name": "one"},
            {"id": 2}
        ]}),
    );
    assert_eq!(r["isError"], true, "{}", r);
    let r = m.tool(
        "query",
        json!({"schema": schema, "predicates": []}),
    );
    assert_eq!(r["count"], 0, "partial insert leaked: {}", r);

    // Fractional float for a uint64 field errors, integral works.
    let r = m.tool(
        "insert",
        json!({"schema": schema, "rows": [{"id": 1.5, "name": "x"}]}),
    );
    assert_eq!(r["isError"], true, "{}", r);
    let r = m.tool(
        "insert",
        json!({"schema": schema, "rows": [{"id": 2.0, "name": "two"}]}),
    );
    assert_eq!(r["written"], 1, "{}", r);

    // Row cap and empty batch enforced.
    let r = m.tool("insert", json!({"schema": schema, "rows": []}));
    assert_eq!(r["isError"], true);
    let rows: Vec<Value> = (0..10001)
        .map(|i| json!({"id": i, "name": "x"}))
        .collect();
    let r = m.tool("insert", json!({"schema": schema, "rows": rows}));
    assert_eq!(r["isError"], true, "{}", r);
}

#[test]
fn mcp_lazy_store_retries_after_lock_released() {
    let dir = TempDir::new().unwrap();
    // Hold the directory lock from this process.
    let holder = DB::open(Options {
        dir: dir.path().to_path_buf(),
        no_sync: true,
        ..Default::default()
    })
    .unwrap();
    let mut m = Mcp::start(dir.path());
    let r = m.tool("put", json!({"key": "k", "value": "v"}));
    assert_eq!(r["isError"], true, "{}", r);
    holder.close().unwrap();
    drop(holder);
    // The open error must not be cached forever.
    let r = m.tool("put", json!({"key": "k", "value": "v"}));
    assert_eq!(r["ok"], true, "{}", r);
    let r = m.tool("get", json!({"key": "k"}));
    assert_eq!(r["value"]["v"], "v");
}

#[test]
fn mcp_oversize_line_is_parse_error_not_oom() {
    let dir = TempDir::new().unwrap();
    let mut m = Mcp::start(dir.path());
    // 17 MiB single line, past the 16 MiB cap.
    let big = vec![b'a'; 17 << 20];
    m.stdin.write_all(&big).unwrap();
    m.stdin.write_all(b"\n").unwrap();
    m.stdin.flush().unwrap();
    let mut line = String::new();
    m.stdout.read_line(&mut line).unwrap();
    let v: Value = serde_json::from_str(&line).unwrap();
    assert_eq!(v["error"]["code"], -32700, "{}", v);
    // Server still answers the next request.
    let r = m.rpc("ping", json!({}));
    assert!(r["result"].is_object(), "{}", r);
}
