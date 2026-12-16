use std::io::{self, BufReader, BufWriter, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering as AtomOrd};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::core::FazeError;
use crate::db::DB;
use crate::resp::{self, Command, ReadResult};

pub const VERSION: &str = env!("CARGO_PKG_VERSION");
pub const COMMAND_COUNT: i64 = 25;
/// Bound on simultaneous client connections. Past this, new
/// connections get an error reply and are closed, so a connection
/// flood cannot spawn unbounded threads.
pub const MAX_CONNECTIONS: usize = 128;
/// Per-read and per-write socket timeouts. A client that drips a
/// partial command forever (slowloris) or never reads its replies
/// is dropped after this long instead of holding a thread and its
/// buffers indefinitely.
pub const CONN_TIMEOUT: Duration = Duration::from_secs(120);

pub struct Server {
    db: DB,
    password: String,
    dir: String,
    started: Instant,
    next_conn_id: AtomicU64,
    active_conns: AtomicUsize,
}

struct ConnState {
    id: u64,
    authed: bool,
    name: String,
}

impl Server {
    pub fn new(db: DB, password: String, dir: String) -> Arc<Self> {
        Arc::new(Self {
            db,
            password,
            dir,
            started: Instant::now(),
            next_conn_id: AtomicU64::new(0),
            active_conns: AtomicUsize::new(0),
        })
    }

    pub fn serve(self: &Arc<Self>, listener: TcpListener) -> io::Result<()> {
        loop {
            match listener.accept() {
                Ok((conn, _)) => {
                    if self.active_conns.fetch_add(1, AtomOrd::AcqRel) >= MAX_CONNECTIONS {
                        self.active_conns.fetch_sub(1, AtomOrd::AcqRel);
                        let mut conn = conn;
                        let _ = conn.set_write_timeout(Some(CONN_TIMEOUT));
                        let _ = resp::write_error(
                            &mut conn,
                            "ERR",
                            "max number of clients reached",
                        );
                        continue;
                    }
                    let srv = Arc::clone(self);
                    let id = srv.next_conn_id.fetch_add(1, AtomOrd::Relaxed) + 1;
                    std::thread::spawn(move || {
                        srv.handle(conn, id);
                        srv.active_conns.fetch_sub(1, AtomOrd::AcqRel);
                    });
                }
                Err(e) => match e.kind() {
                    io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted => {
                        continue;
                    }
                    _ => {
                        // EMFILE/ENFILE: out of file descriptors, usually
                        // a connection flood. Loud, brief backoff, keep
                        // serving; existing connections will drain.
                        if matches!(e.raw_os_error(), Some(24) | Some(23)) {
                            eprintln!("faze-server: accept: {} (backing off)", e);
                            std::thread::sleep(Duration::from_millis(50));
                            continue;
                        }
                        // EINVAL: the listener was shut down under us,
                        // which is how the binary's signal handler stops
                        // the server. That is a clean exit, not a failure.
                        if e.raw_os_error() == Some(22) {
                            return Ok(());
                        }
                        eprintln!("faze-server: accept: {}", e);
                        return Err(e);
                    }
                },
            }
        }
    }

    pub fn handle(&self, conn: TcpStream, conn_id: u64) {
        let _ = conn.set_nodelay(true);
        let _ = conn.set_read_timeout(Some(CONN_TIMEOUT));
        let _ = conn.set_write_timeout(Some(CONN_TIMEOUT));
        let Ok(read_conn) = conn.try_clone() else {
            return;
        };
        let mut r = BufReader::with_capacity(32 * 1024, read_conn);
        let mut w = BufWriter::with_capacity(32 * 1024, conn);
        let mut c = ConnState {
            id: conn_id,
            authed: false,
            name: String::new(),
        };
        loop {
            match resp::read_command(&mut r) {
                Ok(ReadResult::Eof) => break,
                Ok(ReadResult::Cmd(cmd)) => {
                    let keep_open = self.exec(&cmd, &mut w, &mut c);
                    if w.flush().is_err() || !keep_open {
                        break;
                    }
                }
                Err(e) => {
                    let _ = resp::write_error(&mut w, "ERR", &format!("protocol error: {}", e));
                    let _ = w.flush();
                    break;
                }
            }
        }
        let _ = w.flush();
    }

    fn exec<W: Write>(&self, cmd: &Command, w: &mut W, c: &mut ConnState) -> bool {
        let name = cmd.name.as_str();
        if !self.password.is_empty() && !c.authed && !connect_time_command(name) {
            return errf(w, "NOAUTH", "authentication required");
        }
        match name {
            "PING" => match cmd.args.len() {
                0 => simple(w, "PONG"),
                1 => bulk(w, &cmd.args[0]),
                _ => wrong_arity(w, "PING"),
            },
            "ECHO" => {
                if cmd.args.len() != 1 {
                    return wrong_arity(w, "ECHO");
                }
                bulk(w, &cmd.args[0])
            }
            "QUIT" => {
                let _ = resp::write_simple(w, "OK");
                false
            }
            "RESET" => {
                // Redis RESET drops authentication and the client
                // name; keeping auth would leave a pooled
                // connection authenticated for its next user.
                c.authed = false;
                c.name.clear();
                simple(w, "RESET")
            }
            "SELECT" => {
                if cmd.args.len() != 1 {
                    return wrong_arity(w, "SELECT");
                }
                match std::str::from_utf8(&cmd.args[0])
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(0) => simple(w, "OK"),
                    _ => errf(w, "ERR", "faze has a single database; SELECT 0 only"),
                }
            }
            "HELLO" => self.hello_command(cmd, w, c),
            "AUTH" => {
                if cmd.args.len() != 1 && cmd.args.len() != 2 {
                    return wrong_arity(w, "AUTH");
                }
                if self.password.is_empty() {
                    return errf(
                        w,
                        "ERR",
                        "no password is configured; start faze-server with --password",
                    );
                }
                let (user, pw): (&[u8], &[u8]) = if cmd.args.len() == 2 {
                    (&cmd.args[0], &cmd.args[1])
                } else {
                    (b"default", &cmd.args[0])
                };
                if !self.check_password(user, pw) {
                    return errf(w, "WRONGPASS", "invalid username-password pair");
                }
                c.authed = true;
                simple(w, "OK")
            }
            "CLIENT" => self.client_command(cmd, w, c),
            "CONFIG" => self.config_command(cmd, w),
            "COMMAND" => {
                if cmd.args.is_empty() {
                    array_header(w, 0)
                } else {
                    let sub = String::from_utf8_lossy(&cmd.args[0]);
                    if sub.eq_ignore_ascii_case("COUNT") {
                        int_reply(w, COMMAND_COUNT)
                    } else if sub.eq_ignore_ascii_case("DOCS") {
                        array_header(w, 0)
                    } else {
                        unknown(w, name)
                    }
                }
            }
            "INFO" => {
                if cmd.args.len() > 1 {
                    return wrong_arity(w, "INFO");
                }
                self.info(w)
            }
            "DBSIZE" => match self.key_count() {
                Ok(n) => int_reply(w, n),
                Err(e) => engine_err(w, &e),
            },
            "GET" => {
                if cmd.args.len() != 1 {
                    return wrong_arity(w, "GET");
                }
                match self.db.get(&cmd.args[0]) {
                    Ok(v) => bulk(w, &v),
                    Err(FazeError::NotFound) => null(w),
                    Err(e) => engine_err(w, &e),
                }
            }
            "SET" => {
                if cmd.args.len() < 2 {
                    return wrong_arity(w, "SET");
                }
                if cmd.args.len() > 2 {
                    return errf(
                        w,
                        "ERR",
                        "faze-server supports SET key value only (no expiry, NX, XX, GET)",
                    );
                }
                match self.db.put(&cmd.args[0], &cmd.args[1]) {
                    Ok(()) => simple(w, "OK"),
                    Err(e) => engine_err(w, &e),
                }
            }
            "SETNX" => {
                if cmd.args.len() != 2 {
                    return wrong_arity(w, "SETNX");
                }
                match self.setnx(&cmd.args[0], &cmd.args[1]) {
                    Ok(true) => int_reply(w, 1),
                    Ok(false) => int_reply(w, 0),
                    Err(e) => engine_err(w, &e),
                }
            }
            "MSET" => {
                if cmd.args.is_empty() || cmd.args.len() % 2 != 0 {
                    return wrong_arity(w, "MSET");
                }
                match self.mset(&cmd.args) {
                    Ok(()) => simple(w, "OK"),
                    Err(e) => engine_err(w, &e),
                }
            }
            "MGET" => {
                if cmd.args.is_empty() {
                    return wrong_arity(w, "MGET");
                }
                // Collect every result before writing the array
                // header: an engine error mid-array would otherwise
                // desync the connection, leaving the client parsing
                // an error line as an array element and every later
                // reply shifted.
                let mut vals: Vec<Option<Vec<u8>>> = Vec::with_capacity(cmd.args.len());
                for k in &cmd.args {
                    match self.db.get(k) {
                        Ok(v) => vals.push(Some(v)),
                        Err(FazeError::NotFound) => vals.push(None),
                        Err(e) => return engine_err(w, &e),
                    }
                }
                if resp::write_array_header(w, vals.len()).is_err() {
                    return false;
                }
                for v in &vals {
                    let r = match v {
                        Some(v) => resp::write_bulk(w, v),
                        None => resp::write_null(w),
                    };
                    if r.is_err() {
                        return false;
                    }
                }
                true
            }
            "DEL" | "UNLINK" => {
                if cmd.args.is_empty() {
                    return wrong_arity(w, name);
                }
                match self.delete_keys(&cmd.args) {
                    Ok(n) => int_reply(w, n),
                    Err(e) => engine_err(w, &e),
                }
            }
            "EXISTS" => {
                if cmd.args.is_empty() {
                    return wrong_arity(w, "EXISTS");
                }
                let mut n = 0i64;
                for k in &cmd.args {
                    match self.key_exists(k) {
                        Ok(true) => n += 1,
                        Ok(false) => {}
                        Err(e) => return engine_err(w, &e),
                    }
                }
                int_reply(w, n)
            }
            "TYPE" => {
                if cmd.args.len() != 1 {
                    return wrong_arity(w, "TYPE");
                }
                match self.key_exists(&cmd.args[0]) {
                    Ok(true) => simple(w, "string"),
                    Ok(false) => simple(w, "none"),
                    Err(e) => engine_err(w, &e),
                }
            }
            "STRLEN" => {
                if cmd.args.len() != 1 {
                    return wrong_arity(w, "STRLEN");
                }
                match self.db.get(&cmd.args[0]) {
                    Ok(v) => int_reply(w, v.len() as i64),
                    Err(FazeError::NotFound) => int_reply(w, 0),
                    Err(e) => engine_err(w, &e),
                }
            }
            "KEYS" => {
                if cmd.args.len() != 1 {
                    return wrong_arity(w, "KEYS");
                }
                self.keys_reply(w, &cmd.args[0])
            }
            "SCAN" => match parse_scan_args(&cmd.args) {
                Ok((cursor, pat, count)) => self.scan_reply(w, &cursor, &pat, count),
                Err(msg) => errf(w, "ERR", &msg),
            },
            "STATS" => {
                if !cmd.args.is_empty() {
                    return wrong_arity(w, "STATS");
                }
                let s = self.db.stats().to_string();
                bulk(w, s.as_bytes())
            }
            _ => unsupported(w, name),
        }
    }

    pub fn key_count(&self) -> crate::core::Result<i64> {
        let mut it = self.db.new_key_iterator(None, None);
        let mut n = 0i64;
        while it.next() {
            n += 1;
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }
        Ok(n)
    }

    pub fn key_exists(&self, key: &[u8]) -> crate::core::Result<bool> {
        self.db.has(key)
    }

    /// Constant-time password check. Both sides are hashed first
    /// so the comparison loop runs over a fixed length and leaks
    /// neither the password length nor a matching prefix through
    /// timing. Only the default user exists.
    fn check_password(&self, user: &[u8], pw: &[u8]) -> bool {
        use sha2::{Digest, Sha256};
        let user_ok = user == b"default";
        let a = Sha256::digest(pw);
        let b = Sha256::digest(self.password.as_bytes());
        let mut diff = 0u8;
        for i in 0..a.len() {
            diff |= a[i] ^ b[i];
        }
        user_ok && diff == 0
    }

    /// SETNX as one transaction: the existence check is in the
    /// read set, so a concurrent write to the key conflicts at
    /// commit and the retry observes it. Exactly one of two racing
    /// SETNX calls on a fresh key reports 1.
    fn setnx(&self, key: &[u8], value: &[u8]) -> crate::core::Result<bool> {
        loop {
            let t = self.db.new_txn();
            match t.get(key) {
                Ok(_) => {
                    let _ = t.rollback();
                    return Ok(false);
                }
                Err(FazeError::NotFound) => {}
                Err(e) => {
                    let _ = t.rollback();
                    return Err(e);
                }
            }
            t.set(key, value)?;
            match t.commit() {
                Ok(()) => return Ok(true),
                Err(FazeError::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// MSET as one transaction: all pairs land in a single batch
    /// under one sequence, or none do. A concurrent write to any
    /// of the keys conflicts and the whole batch retries.
    fn mset(&self, args: &[Vec<u8>]) -> crate::core::Result<()> {
        loop {
            let t = self.db.new_txn();
            for pair in args.chunks_exact(2) {
                if let Err(e) = t.set(&pair[0], &pair[1]) {
                    let _ = t.rollback();
                    return Err(e);
                }
            }
            match t.commit() {
                Ok(()) => return Ok(()),
                Err(FazeError::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    /// DEL/UNLINK as one transaction: existence is read inside
    /// the transaction and the deletes commit atomically, so the
    /// count is the number of keys this call actually removed,
    /// even when another connection deletes the same keys
    /// concurrently (the loser conflicts, retries, and counts 0).
    /// A key listed twice counts once.
    fn delete_keys(&self, keys: &[Vec<u8>]) -> crate::core::Result<i64> {
        loop {
            let t = self.db.new_txn();
            let mut deleted = 0i64;
            let mut failed: Option<FazeError> = None;
            for k in keys {
                match t.get(k) {
                    Ok(_) => {
                        if let Err(e) = t.delete(k) {
                            failed = Some(e);
                            break;
                        }
                        deleted += 1;
                    }
                    Err(FazeError::NotFound) => {}
                    Err(e) => {
                        failed = Some(e);
                        break;
                    }
                }
            }
            if let Some(e) = failed {
                let _ = t.rollback();
                return Err(e);
            }
            match t.commit() {
                Ok(()) => return Ok(deleted),
                Err(FazeError::Conflict) => continue,
                Err(e) => return Err(e),
            }
        }
    }

    pub fn keys_reply<W: Write>(&self, w: &mut W, pattern: &[u8]) -> bool {
        let mut it = self.db.new_key_iterator(None, None);
        let mut keys: Vec<Vec<u8>> = Vec::new();
        while it.next() {
            let e = it.entry().unwrap();
            if pattern == b"*" || glob_match(pattern, e.key) {
                keys.push(e.key.to_vec());
            }
        }
        if let Some(e) = it.take_err() {
            return engine_err(w, &e);
        }
        if resp::write_array_header(w, keys.len()).is_err() {
            return false;
        }
        for k in keys {
            if resp::write_bulk(w, &k).is_err() {
                return false;
            }
        }
        true
    }

    /// SCAN with a key-based cursor. The cursor the server hands
    /// back is "k:" plus the hex of the last examined key, and the
    /// next page seeks straight to it instead of re-walking the
    /// keyspace from the start, so a full walk is O(n) pages of
    /// work rather than O(n^2) positional skipping. "0" starts a
    /// walk and is returned when it ends. A plain integer cursor
    /// from an older server is still accepted with its old
    /// positional meaning, so a walk in progress across an upgrade
    /// finishes; new pages always return key cursors. Keys
    /// inserted behind the cursor during a walk may be missed and
    /// keys inserted ahead of it may appear, the usual SCAN
    /// guarantee; a key present for the whole walk is returned
    /// exactly once. COUNT is a page-size hint capped at
    /// SCAN_COUNT_MAX matching keys per page.
    pub fn scan_reply<W: Write>(&self, w: &mut W, cursor: &ScanCursor, pattern: &[u8], count: usize) -> bool {
        let count = count.min(SCAN_COUNT_MAX);
        let (start, skip_pos, resume_after): (Option<Vec<u8>>, usize, Option<Vec<u8>>) =
            match cursor {
                ScanCursor::Start => (None, 0, None),
                ScanCursor::AfterKey(k) => (Some(k.clone()), 0, Some(k.clone())),
                ScanCursor::LegacyPos(n) => (None, *n, None),
            };
        let mut it = self.db.new_key_iterator(start.as_deref(), None);
        let mut page: Vec<Vec<u8>> = Vec::with_capacity(count.min(1024));
        let mut pos = 0usize;
        let mut examined = 0usize;
        let mut last_examined: Option<Vec<u8>> = None;
        let mut more = false;
        while it.next() {
            let e = it.entry().unwrap();
            if let Some(ref resume) = resume_after {
                if e.key <= resume.as_slice() {
                    continue;
                }
            }
            if pos < skip_pos {
                pos += 1;
                last_examined = Some(e.key.to_vec());
                continue;
            }
            // COUNT bounds both the page and the keys examined
            // to fill it, so a rare MATCH cannot make one call
            // walk the whole keyspace; the cursor advances past
            // the examined keys and the client loops.
            if page.len() >= count || examined >= count {
                // One more key exists past this page. The cursor
                // points at the last key this page examined, so
                // the next page re-examines from just after it and
                // nothing is skipped or repeated.
                more = true;
                break;
            }
            last_examined = Some(e.key.to_vec());
            examined += 1;
            pos += 1;
            if pattern == b"*" || pattern.is_empty() || glob_match(pattern, e.key) {
                page.push(e.key.to_vec());
            }
        }
        if let Some(e) = it.take_err() {
            return engine_err(w, &e);
        }
        // A page that filled exactly at the end of the keyspace
        // has more == false and ends the walk with cursor 0. A
        // page that examined keys but matched none still advances
        // the cursor past them.
        let next = if more {
            match &last_examined {
                Some(k) => format!("k:{}", hex_encode(k)),
                None => "0".to_string(),
            }
        } else {
            "0".to_string()
        };
        if resp::write_array_header(w, 2).is_err() {
            return false;
        }
        if resp::write_bulk_str(w, &next).is_err() {
            return false;
        }
        if resp::write_array_header(w, page.len()).is_err() {
            return false;
        }
        for k in page {
            if resp::write_bulk(w, &k).is_err() {
                return false;
            }
        }
        true
    }

    fn client_command<W: Write>(&self, cmd: &Command, w: &mut W, c: &mut ConnState) -> bool {
        if cmd.args.is_empty() {
            return wrong_arity(w, "CLIENT");
        }
        let sub = String::from_utf8_lossy(&cmd.args[0]);
        if sub.eq_ignore_ascii_case("ID") {
            int_reply(w, c.id as i64)
        } else if sub.eq_ignore_ascii_case("SETNAME") {
            if cmd.args.len() != 2 || cmd.args[1].iter().any(|&b| b == b' ' || b == b'\n' || b == b'\r') {
                return errf(w, "ERR", "CLIENT SETNAME must be one token without spaces");
            }
            c.name = String::from_utf8_lossy(&cmd.args[1]).into_owned();
            simple(w, "OK")
        } else if sub.eq_ignore_ascii_case("GETNAME") {
            bulk(w, c.name.as_bytes())
        } else if sub.eq_ignore_ascii_case("INFO") {
            simple(w, &format!("id={} name={}", c.id, c.name))
        } else if sub.eq_ignore_ascii_case("SETINFO")
            || sub.eq_ignore_ascii_case("NO-EVICT")
            || sub.eq_ignore_ascii_case("NO-TOUCH")
            || sub.eq_ignore_ascii_case("UNPAUSE")
        {
            simple(w, "OK")
        } else if sub.eq_ignore_ascii_case("LIST") {
            let line = format!("id={} name={}\n", c.id, c.name);
            bulk(w, line.as_bytes())
        } else {
            errf(w, "ERR", &format!("unknown CLIENT subcommand {:?}", sub))
        }
    }

    fn config_command<W: Write>(&self, cmd: &Command, w: &mut W) -> bool {
        if cmd.args.is_empty() {
            return wrong_arity(w, "CONFIG");
        }
        let sub = String::from_utf8_lossy(&cmd.args[0]);
        if sub.eq_ignore_ascii_case("GET") {
            if cmd.args.len() != 2 {
                return wrong_arity(w, "CONFIG GET");
            }
            let pat = &cmd.args[1];
            let mut matched: Vec<(&str, &str)> = CONFIG_PARAMS
                .iter()
                .copied()
                .filter(|(k, _)| pat == b"*" || glob_match(pat, k.as_bytes()))
                .collect();
            if pat == b"*" || glob_match(pat, b"dir") {
                matched.push(("dir", self.dir.as_str()));
            }
            if resp::write_array_header(w, matched.len() * 2).is_err() {
                return false;
            }
            for (k, v) in matched {
                let _ = resp::write_bulk_str(w, k);
                let _ = resp::write_bulk_str(w, v);
            }
            true
        } else if sub.eq_ignore_ascii_case("SET") {
            if cmd.args.len() < 3 || cmd.args.len() % 2 == 0 {
                return wrong_arity(w, "CONFIG SET");
            }
            // No parameter is settable at runtime. Say so instead
            // of replying OK for a change that never happened.
            let name = String::from_utf8_lossy(&cmd.args[1]).into_owned();
            if name.eq_ignore_ascii_case("dir")
                || CONFIG_PARAMS.iter().any(|(k, _)| k.eq_ignore_ascii_case(&name))
            {
                errf(
                    w,
                    "ERR",
                    &format!(
                        "CONFIG SET {} is not supported: faze-server parameters are fixed at startup",
                        name
                    ),
                )
            } else {
                errf(w, "ERR", &format!("unknown CONFIG parameter {:?}", name))
            }
        } else if sub.eq_ignore_ascii_case("RESETSTAT") {
            errf(w, "ERR", "CONFIG RESETSTAT is not supported: faze-server keeps no resettable statistics")
        } else if sub.eq_ignore_ascii_case("REWRITE") {
            errf(w, "ERR", "CONFIG REWRITE is not supported: faze-server has no config file")
        } else {
            errf(w, "ERR", &format!("unknown CONFIG subcommand {:?}", sub))
        }
    }

    fn info<W: Write>(&self, w: &mut W) -> bool {
        use std::fmt::Write as FmtWrite;
        let mut b = String::with_capacity(512);
        let _ = write!(
            b,
            "# Server\r\nfaze_version:{}\r\nredis_compat:resp2\r\nprocess_id:{}\r\nuptime_in_seconds:{}\r\n# Storage\r\n",
            VERSION,
            std::process::id(),
            self.started.elapsed().as_secs()
        );
        let st = self.db.stats();
        let _ = write!(
            b,
            "visible_seq:{}\r\nmemtable_bytes:{}\r\nwal_bytes:{}\r\n",
            st.visible_seq, st.memtable_bytes, st.wal_bytes
        );
        for l in &st.levels {
            let _ = write!(b, "level_{}_files:{}\r\n", l.level, l.files);
        }
        bulk(w, b.as_bytes())
    }

    fn hello_command<W: Write>(&self, cmd: &Command, w: &mut W, c: &mut ConnState) -> bool {
        // HELLO [proto] [AUTH user pass] [SETNAME name]
        let mut i = 0usize;
        if i < cmd.args.len() {
            if let Ok(n) = std::str::from_utf8(&cmd.args[i])
                .unwrap_or("")
                .parse::<i64>()
            {
                if n != 2 {
                    return errf(
                        w,
                        "NOPROTO",
                        "unsupported protocol version; faze-server speaks RESP2",
                    );
                }
                i += 1;
            }
        }
        let mut auth: Option<(&[u8], &[u8])> = None;
        let mut setname: Option<&[u8]> = None;
        while i < cmd.args.len() {
            let opt = String::from_utf8_lossy(&cmd.args[i]);
            if opt.eq_ignore_ascii_case("AUTH") {
                if i + 2 >= cmd.args.len() {
                    return errf(w, "ERR", "HELLO AUTH needs a username and password");
                }
                auth = Some((&cmd.args[i + 1], &cmd.args[i + 2]));
                i += 3;
            } else if opt.eq_ignore_ascii_case("SETNAME") {
                if i + 1 >= cmd.args.len() {
                    return errf(w, "ERR", "HELLO SETNAME needs a name");
                }
                setname = Some(&cmd.args[i + 1]);
                i += 2;
            } else {
                return errf(w, "ERR", &format!("unknown HELLO option {:?}", opt));
            }
        }
        if let Some((user, pw)) = auth {
            if self.password.is_empty() {
                return errf(
                    w,
                    "ERR",
                    "no password is configured; start faze-server with --password",
                );
            }
            if !self.check_password(user, pw) {
                return errf(w, "WRONGPASS", "invalid username-password pair");
            }
            c.authed = true;
        }
        if let Some(name) = setname {
            c.name = String::from_utf8_lossy(name).into_owned();
        }
        self.hello(w, c)
    }

    fn hello<W: Write>(&self, w: &mut W, c: &ConnState) -> bool {
        // Redis HELLO shape: a flat map where proto and id are
        // integers and modules is an (empty) array, not bulk
        // strings. Clients that type-check the reply reject the
        // all-bulk form.
        if resp::write_array_header(w, 14).is_err() {
            return false;
        }
        let _ = resp::write_bulk_str(w, "server");
        let _ = resp::write_bulk_str(w, "faze");
        let _ = resp::write_bulk_str(w, "version");
        let _ = resp::write_bulk_str(w, VERSION);
        let _ = resp::write_bulk_str(w, "proto");
        let _ = resp::write_int(w, 2);
        let _ = resp::write_bulk_str(w, "id");
        let _ = resp::write_int(w, c.id as i64);
        let _ = resp::write_bulk_str(w, "mode");
        let _ = resp::write_bulk_str(w, "standalone");
        let _ = resp::write_bulk_str(w, "role");
        let _ = resp::write_bulk_str(w, "master");
        let _ = resp::write_bulk_str(w, "modules");
        resp::write_array_header(w, 0).is_ok()
    }
}

/// Largest page SCAN returns, however large COUNT is.
pub const SCAN_COUNT_MAX: usize = 100_000;

/// Parameters CONFIG GET reports. `dir` is added per-server.
/// None of them is settable at runtime.
const CONFIG_PARAMS: [(&str, &str); 6] = [
    ("maxmemory", "0"),
    ("maxmemory-policy", "noeviction"),
    ("databases", "1"),
    ("save", ""),
    ("appendonly", "no"),
    ("timeout", "0"),
];

pub enum ScanCursor {
    Start,
    AfterKey(Vec<u8>),
    LegacyPos(usize),
}

fn hex_encode(b: &[u8]) -> String {
    let mut out = String::with_capacity(b.len() * 2);
    for byte in b {
        out.push_str(&format!("{:02x}", byte));
    }
    out
}

fn hex_decode(s: &str) -> Option<Vec<u8>> {
    if s.len() % 2 != 0 {
        return None;
    }
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(s.len() / 2);
    let val = |c: u8| -> Option<u8> {
        match c {
            b'0'..=b'9' => Some(c - b'0'),
            b'a'..=b'f' => Some(c - b'a' + 10),
            b'A'..=b'F' => Some(c - b'A' + 10),
            _ => None,
        }
    };
    let mut i = 0;
    while i < bytes.len() {
        out.push((val(bytes[i])? << 4) | val(bytes[i + 1])?);
        i += 2;
    }
    Some(out)
}

fn parse_scan_cursor(raw: &[u8]) -> Result<ScanCursor, String> {
    if raw == b"0" {
        return Ok(ScanCursor::Start);
    }
    if let Some(hex) = raw.strip_prefix(b"k:") {
        let hex = std::str::from_utf8(hex).map_err(|_| "invalid cursor".to_string())?;
        return hex_decode(hex)
            .map(ScanCursor::AfterKey)
            .ok_or_else(|| "invalid cursor".to_string());
    }
    // Plain integer: a positional cursor issued by an older
    // server. Kept so a walk in progress across an upgrade
    // finishes instead of erroring.
    let text = String::from_utf8_lossy(raw);
    text.parse::<usize>()
        .map(ScanCursor::LegacyPos)
        .map_err(|_| format!("invalid cursor {:?}", text))
}

fn parse_scan_args(args: &[Vec<u8>]) -> Result<(ScanCursor, Vec<u8>, usize), String> {
    if args.is_empty() {
        return Err("wrong number of arguments for \"SCAN\"".to_string());
    }
    let cursor = parse_scan_cursor(&args[0])?;
    let mut pat: Vec<u8> = b"*".to_vec();
    let mut cnt = 10usize;
    let mut i = 1usize;
    while i < args.len() {
        let opt = String::from_utf8_lossy(&args[i]);
        if opt.eq_ignore_ascii_case("MATCH") {
            if i + 1 >= args.len() {
                return Err("wrong number of arguments for \"SCAN MATCH\"".to_string());
            }
            pat = args[i + 1].clone();
            i += 2;
        } else if opt.eq_ignore_ascii_case("COUNT") {
            if i + 1 >= args.len() {
                return Err("wrong number of arguments for \"SCAN COUNT\"".to_string());
            }
            let cnt_str = String::from_utf8_lossy(&args[i + 1]);
            let n = cnt_str
                .parse::<isize>()
                .ok()
                .filter(|&v| v > 0)
                .ok_or_else(|| "COUNT must be a positive integer".to_string())?;
            cnt = n as usize;
            i += 2;
        } else {
            return Err(format!(
                "unsupported SCAN option {:?} (faze-server supports MATCH and COUNT)",
                opt
            ));
        }
    }
    Ok((cursor, pat, cnt))
}

fn connect_time_command(name: &str) -> bool {
    // CONFIG is deliberately not connect-time: CONFIG GET reports
    // the data directory path, which an unauthenticated client
    // must not learn. AUTH, HELLO, QUIT, RESET and COMMAND carry
    // no server state.
    matches!(name, "AUTH" | "HELLO" | "QUIT" | "RESET" | "COMMAND")
}

fn unsupported<W: Write>(w: &mut W, name: &str) -> bool {
    match name {
        "FLUSHDB" | "FLUSHALL" => errf(
            w,
            "ERR",
            &format!(
                "faze-server does not support {} (destructive keyspace commands are not part of the subset)",
                name
            ),
        ),
        "EXPIRE" | "PEXPIRE" | "EXPIREAT" | "TTL" | "PTTL" | "PERSIST" | "SETEX" | "GETEX"
        | "GETDEL" | "INCR" | "INCRBY" | "DECR" | "DECRBY" | "APPEND" | "GETSET" | "SETRANGE"
        | "GETRANGE" => errf(
            w,
            "ERR",
            &format!(
                "faze-server does not support {} (keys have no TTL or counters; see README, supported command subset)",
                name
            ),
        ),
        "SUBSCRIBE" | "PSUBSCRIBE" | "UNSUBSCRIBE" | "PUNSUBSCRIBE" | "PUBLISH" => {
            errf(w, "ERR", &format!("faze-server does not support {} (no pub/sub)", name))
        }
        "MULTI" | "EXEC" | "DISCARD" | "WATCH" | "UNWATCH" => errf(
            w,
            "ERR",
            &format!(
                "faze-server does not support {} (each command commits on its own)",
                name
            ),
        ),
        "HSET" | "HGET" | "HDEL" | "HGETALL" | "LPUSH" | "RPUSH" | "LPOP" | "RPOP"
        | "LRANGE" | "SADD" | "SMEMBERS" | "ZADD" | "ZRANGE" => errf(
            w,
            "ERR",
            &format!(
                "faze-server does not support {} (faze stores flat string keys)",
                name
            ),
        ),
        _ => unknown(w, name),
    }
}

fn unknown<W: Write>(w: &mut W, name: &str) -> bool {
    errf(w, "ERR", &format!("unknown command {:?}", name))
}

fn wrong_arity<W: Write>(w: &mut W, name: &str) -> bool {
    errf(w, "ERR", &format!("wrong number of arguments for {:?}", name))
}

fn errf<W: Write>(w: &mut W, code: &str, msg: &str) -> bool {
    let _ = resp::write_error(w, code, msg);
    true
}

fn simple<W: Write>(w: &mut W, s: &str) -> bool {
    resp::write_simple(w, s).is_ok()
}

fn bulk<W: Write>(w: &mut W, b: &[u8]) -> bool {
    resp::write_bulk(w, b).is_ok()
}

fn null<W: Write>(w: &mut W) -> bool {
    resp::write_null(w).is_ok()
}

fn int_reply<W: Write>(w: &mut W, n: i64) -> bool {
    resp::write_int(w, n).is_ok()
}

fn array_header<W: Write>(w: &mut W, n: usize) -> bool {
    resp::write_array_header(w, n).is_ok()
}

fn engine_err<W: Write>(w: &mut W, err: &FazeError) -> bool {
    if err.is_locked() {
        errf(w, "ERR", "data directory locked by another process")
    } else {
        errf(w, "ERR", &err.to_string())
    }
}

pub fn glob_match(pattern: &[u8], key: &[u8]) -> bool {
    let mut px = 0usize;
    let mut kx = 0usize;
    let mut star_p: Option<usize> = None;
    let mut star_k = 0usize;
    while kx < key.len() {
        if px < pattern.len() {
            match pattern[px] {
                b'*' => {
                    star_p = Some(px);
                    star_k = kx;
                    px += 1;
                    continue;
                }
                b'?' => {
                    px += 1;
                    kx += 1;
                    continue;
                }
                b'[' => {
                    if let Some(end) = class_end(pattern, px) {
                        if class_contains(&pattern[px + 1..end], key[kx]) {
                            px = end + 1;
                            kx += 1;
                            continue;
                        }
                    }
                }
                b'\\' => {
                    if px + 1 < pattern.len() && pattern[px + 1] == key[kx] {
                        px += 2;
                        kx += 1;
                        continue;
                    }
                }
                c => {
                    if c == key[kx] {
                        px += 1;
                        kx += 1;
                        continue;
                    }
                }
            }
        }
        if let Some(sp) = star_p {
            star_k += 1;
            px = sp + 1;
            kx = star_k;
            continue;
        }
        return false;
    }
    while px < pattern.len() && pattern[px] == b'*' {
        px += 1;
    }
    px == pattern.len()
}

fn class_end(pattern: &[u8], open: usize) -> Option<usize> {
    let mut i = open + 1;
    if i < pattern.len() && (pattern[i] == b'^' || pattern[i] == b'!') {
        i += 1;
    }
    if i < pattern.len() && pattern[i] == b']' {
        i += 1;
    }
    while i < pattern.len() && pattern[i] != b']' {
        i += 1;
    }
    if i >= pattern.len() {
        None
    } else {
        Some(i)
    }
}

fn class_contains(mut body: &[u8], c: u8) -> bool {
    let mut neg = false;
    if !body.is_empty() && (body[0] == b'^' || body[0] == b'!') {
        neg = true;
        body = &body[1..];
    }
    let mut matched = false;
    let mut i = 0usize;
    while i < body.len() {
        if i + 2 < body.len() && body[i + 1] == b'-' {
            if body[i] <= c && c <= body[i + 2] {
                matched = true;
            }
            i += 3;
        } else {
            if body[i] == c {
                matched = true;
            }
            i += 1;
        }
    }
    matched != neg
}

/// Resolve encryption key material from --keyfile / --keyenv.
///
/// Semantics that deployments rely on, kept explicit:
/// - keyfile: exactly 32 bytes is raw key material; anything else
///   must be valid UTF-8 text, trimmed. Non-UTF8 files of other
///   lengths are rejected instead of being lossy-mangled into a
///   different key than the operator wrote.
/// - keyenv empty string: encryption disabled, even if explicit.
/// - keyenv naming a set, non-empty variable: that value is the key.
/// - keyenv unset or empty: an error when the operator passed
///   --keyenv explicitly (a typo must not silently open plaintext),
///   and unencrypted when it is merely the FAZE_MASTER_KEY default
///   nobody set.
pub fn load_encryption_key(
    keyfile: &str,
    keyenv: &str,
    keyenv_explicit: bool,
) -> crate::core::Result<Option<Arc<crate::encrypt::EncryptionConfig>>> {
    let material: Option<Vec<u8>> = if !keyfile.is_empty() {
        let b = std::fs::read(keyfile)
            .map_err(|e| FazeError::Other(format!("keyfile: {}", e)))?;
        if b.len() == 32 {
            Some(b)
        } else {
            let text = String::from_utf8(b).map_err(|_| {
                FazeError::Other(
                    "keyfile: not 32 raw bytes and not valid UTF-8 text".into(),
                )
            })?;
            let trimmed = text.trim();
            if trimmed.is_empty() {
                return Err(FazeError::Other("keyfile: empty".into()));
            }
            Some(trimmed.as_bytes().to_vec())
        }
    } else if !keyenv.is_empty() {
        match std::env::var(keyenv) {
            Ok(v) if !v.is_empty() => Some(v.into_bytes()),
            Ok(_) | Err(std::env::VarError::NotPresent) => {
                if keyenv_explicit {
                    return Err(FazeError::Other(format!(
                        "keyenv: environment variable {} is unset or empty; refusing to open unencrypted",
                        keyenv
                    )));
                }
                None
            }
            Err(std::env::VarError::NotUnicode(_)) => {
                return Err(FazeError::Other(format!(
                    "keyenv: environment variable {} is not valid UTF-8",
                    keyenv
                )));
            }
        }
    } else {
        None
    };

    match material {
        None => Ok(None),
        Some(m) => {
            let cfg = crate::encrypt::EncryptionConfig::new(&m)
                .map_err(|e| FazeError::Other(format!("encryption key: {}", e)))?;
            Ok(Some(Arc::new(cfg)))
        }
    }
}
