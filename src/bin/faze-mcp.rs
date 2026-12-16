use std::io::{self, BufRead, BufReader, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::process;
use std::sync::Arc;

use base64::engine::general_purpose::STANDARD as BASE64_STD;
use base64::Engine;
use serde::Deserialize;
use serde_json::{json, Map, Value};

use faze::query::{compile, Field, FieldType, Op, Predicate, Schema, Tuple, Value as QValue};
use faze::server::load_encryption_key;
use faze::{verify, EncryptionConfig, FazeError, Options, DB};

const VERSION: &str = env!("CARGO_PKG_VERSION");

/// Largest scan/query limit, matching the advertised schema.
/// Enforced during execution: iteration stops at the limit
/// instead of materializing the whole range and truncating.
const MAX_LIMIT: usize = 100_000;
/// Largest insert batch, matching the advertised schema.
const MAX_INSERT_ROWS: usize = 10_000;
/// Largest single JSON-RPC line accepted on stdin. A line past
/// this is drained and answered with a parse error; the server
/// keeps running. 16 MiB holds a base64 value of about 12 MiB.
const MAX_LINE_BYTES: usize = 16 << 20;

fn parse_limit(a: &Map<String, Value>) -> Result<usize, String> {
    match a.get("limit") {
        None | Some(Value::Null) => Ok(1000),
        Some(v) => match v.as_u64() {
            Some(n) if n >= 1 && n <= MAX_LIMIT as u64 => Ok(n as usize),
            _ => Err(format!(
                "limit must be an integer between 1 and {}",
                MAX_LIMIT
            )),
        },
    }
}

#[derive(Deserialize)]
struct RpcReq {
    #[serde(default)]
    _jsonrpc: Option<String>,
    #[serde(default)]
    id: Option<Value>,
    #[serde(default)]
    method: String,
    #[serde(default)]
    params: Value,
}

struct CliFlags {
    dir: String,
    nosync: bool,
    profile: String,
    keyfile: String,
    keyenv: String,
    keyenv_explicit: bool,
}

fn parse_bool_flag(name: &str, eq_val: Option<String>) -> bool {
    // The Go flag spellings this CLI has always accepted, plus
    // the explicit false spellings. Anything else is a usage
    // error instead of silently meaning false: --nosync=garbage
    // used to turn sync back on (or off) without a word.
    match eq_val.as_deref() {
        None => true,
        Some("true" | "1" | "t" | "T" | "TRUE" | "True") => true,
        Some("false" | "0" | "f" | "F" | "FALSE" | "False") => false,
        Some(v) => {
            eprintln!("faze-mcp: invalid boolean value {:?} for -{}", v, name);
            process::exit(2);
        }
    }
}

fn parse_flags() -> CliFlags {
    let mut cfg = CliFlags {
        dir: "faze-data".to_string(),
        nosync: false,
        profile: String::new(),
        keyfile: String::new(),
        keyenv: "FAZE_MASTER_KEY".to_string(),
        keyenv_explicit: false,
    };
    // args_os, not args: a non-UTF8 argument must be a clean
    // usage error, not a panic inside std.
    let raw: Vec<std::ffi::OsString> = std::env::args_os().skip(1).collect();
    let mut i = 0;
    while i < raw.len() {
        let Some(a) = raw[i].to_str() else {
            eprintln!("faze-mcp: argument is not valid UTF-8");
            process::exit(2);
        };
        if a == "--" {
            if i + 1 < raw.len() {
                eprintln!("faze-mcp: unexpected argument {:?}", raw[i + 1]);
                process::exit(2);
            }
            break;
        }
        if !a.starts_with('-') || a == "-" {
            eprintln!("faze-mcp: unexpected argument {:?}", a);
            process::exit(2);
        }
        let trimmed = a.trim_start_matches('-');
        let (name, eq_val) = match trimmed.split_once('=') {
            Some((k, v)) => (k, Some(v.to_string())),
            None => (trimmed, None),
        };
        match name {
            "nosync" => cfg.nosync = parse_bool_flag(name, eq_val),
            "dir" | "profile" | "keyfile" | "keyenv" => {
                let val = if let Some(v) = eq_val {
                    v
                } else {
                    i += 1;
                    if i >= raw.len() {
                        eprintln!("faze-mcp: flag needs an argument: -{}", name);
                        process::exit(2);
                    }
                    match raw[i].to_str() {
                        Some(v) => v.to_string(),
                        None => {
                            eprintln!("faze-mcp: flag -{} value is not valid UTF-8", name);
                            process::exit(2);
                        }
                    }
                };
                match name {
                    "dir" => cfg.dir = val,
                    "profile" => cfg.profile = val,
                    "keyfile" => cfg.keyfile = val,
                    "keyenv" => {
                        cfg.keyenv = val;
                        cfg.keyenv_explicit = true;
                    }
                    _ => unreachable!(),
                }
            }
            other => {
                eprintln!("faze-mcp: unknown flag: -{}", other);
                process::exit(2);
            }
        }
        i += 1;
    }
    cfg
}

fn write_result<W: Write>(out: &mut W, id: &Value, result: &Value) {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": id,
        "result": result,
    });
    if let Ok(buf) = serde_json::to_vec(&payload) {
        let _ = out.write_all(&buf);
        let _ = out.write_all(b"\n");
        let _ = out.flush();
    }
}

fn write_err<W: Write>(out: &mut W, id: &Value, code: i32, msg: &str) {
    let payload = json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": { "code": code, "message": msg },
    });
    if let Ok(buf) = serde_json::to_vec(&payload) {
        let _ = out.write_all(&buf);
        let _ = out.write_all(b"\n");
        let _ = out.flush();
    }
}

fn tools_list() -> Value {
    let schema_prop = json!({
        "type": "object",
        "properties": {
            "table": { "type": "string" },
            "fields": {
                "type": "array",
                "items": {
                    "type": "object",
                    "properties": {
                        "name": { "type": "string" },
                        "type": { "type": "string", "enum": ["uint64", "int64", "string", "bytes"] },
                        "in_key": { "type": "boolean" }
                    },
                    "required": ["name", "type"]
                }
            }
        },
        "required": ["table", "fields"]
    });
    let bytes_param = json!({
        "description": "byte content: a plain string, or {\"b64\": \"...\"} for binary",
        "oneOf": [
            { "type": "string" },
            { "type": "object", "properties": { "b64": { "type": "string" } }, "required": ["b64"] }
        ]
    });
    json!([
        {
            "name": "put",
            "description": "store a value under a key (durable by default)",
            "inputSchema": {
                "type": "object",
                "properties": { "key": bytes_param, "value": bytes_param },
                "required": ["key", "value"]
            }
        },
        {
            "name": "get",
            "description": "fetch one key; returns found=false when absent",
            "inputSchema": {
                "type": "object",
                "properties": { "key": bytes_param },
                "required": ["key"]
            }
        },
        {
            "name": "delete",
            "description": "delete a key",
            "inputSchema": {
                "type": "object",
                "properties": { "key": bytes_param },
                "required": ["key"]
            }
        },
        {
            "name": "scan",
            "description": "read keys in a range, inclusive on both ends; omit bounds for everything. iteration stops at limit (default 1000, maximum 100000) and reports truncated",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "start": bytes_param,
                    "end": bytes_param,
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100000 }
                }
            }
        },
        {
            "name": "stats",
            "description": "engine statistics: per-level file counts and bytes, WAL and memtable sizes, visible sequence",
            "inputSchema": { "type": "object" }
        },
        {
            "name": "verify",
            "description": "check every file offline (manifest, SST blocks and bloom filters, WAL replayability); returns per-file results",
            "inputSchema": { "type": "object" }
        },
        {
            "name": "insert",
            "description": "write rows through a typed schema (key and value are prefix-encoded exactly as the Go API encodes them)",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "schema": schema_prop,
                    "rows": { "type": "array", "items": { "type": "object" }, "minItems": 1, "maxItems": 10000 }
                },
                "required": ["schema", "rows"]
            }
        },
        {
            "name": "query",
            "description": "run a typed query through faze's compiled plans. schema fields marked in_key are prefix-encoded into keys, so the LSM's sorted order is the index; key predicates become bounded seeks, others filter",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "schema": schema_prop,
                    "predicates": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "field": { "type": "string" },
                                "op": { "type": "string", "enum": ["eq", "ne", "gt", "ge", "lt", "le"] },
                                "value": {}
                            },
                            "required": ["field", "op", "value"]
                        }
                    },
                    "limit": { "type": "integer", "minimum": 1, "maximum": 100000 }
                },
                "required": ["schema", "predicates"]
            }
        }
    ])
}

fn to_bytes(v: Option<&Value>) -> Result<Vec<u8>, String> {
    match v {
        Some(Value::String(s)) => Ok(s.as_bytes().to_vec()),
        Some(Value::Object(m)) => {
            if let Some(Value::String(b)) = m.get("b64") {
                BASE64_STD
                    .decode(b)
                    .map_err(|e| format!("invalid base64: {}", e))
            } else {
                Err("byte argument must be a string or {\"b64\": \"...\"}".to_string())
            }
        }
        _ => Err("byte argument must be a string or {\"b64\": \"...\"}".to_string()),
    }
}

fn b64able(b: &[u8]) -> Value {
    match std::str::from_utf8(b) {
        Ok(s) => json!({ "v": s }),
        Err(_) => json!({ "v_b64": BASE64_STD.encode(b) }),
    }
}

fn text_res(res: Value) -> Value {
    let s = serde_json::to_string(&res).unwrap_or_else(|_| "{}".to_string());
    json!({ "content": [{ "type": "text", "text": s }] })
}

fn fail_res(msg: &str) -> Value {
    json!({ "isError": true, "content": [{ "type": "text", "text": msg }] })
}

fn parse_schema(a: &Map<String, Value>) -> Result<Schema, String> {
    let sm = a
        .get("schema")
        .and_then(|v| v.as_object())
        .ok_or_else(|| "schema.table is required".to_string())?;
    let table = sm
        .get("table")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "schema.table is required".to_string())?
        .to_string();
    let fms = sm
        .get("fields")
        .and_then(|v| v.as_array())
        .ok_or_else(|| "schema.fields must not be empty".to_string())?;
    let mut fields = Vec::with_capacity(fms.len());
    for fm in fms {
        let obj = fm
            .as_object()
            .ok_or_else(|| "schema field must be an object".to_string())?;
        let fname = obj
            .get("name")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let ftype = obj.get("type").and_then(|v| v.as_str()).unwrap_or("");
        let in_key = obj
            .get("in_key")
            .and_then(|v| v.as_bool())
            .unwrap_or(false);
        let ft = match ftype {
            "uint64" => FieldType::Uint64,
            "int64" => FieldType::Int64,
            "string" => FieldType::String,
            "bytes" => FieldType::Bytes,
            _ => return Err(format!("unknown field type {:?}", ftype)),
        };
        fields.push(Field {
            name: fname,
            field_type: ft,
            in_key,
        });
    }
    if fields.is_empty() {
        return Err("schema.fields must not be empty".to_string());
    }
    Ok(Schema { table, fields })
}

fn coerce(schema: &Schema, field_name: &str, v: Option<&Value>) -> Result<QValue, String> {
    let ftype = schema
        .fields
        .iter()
        .find(|f| f.name == field_name)
        .map(|f| f.field_type)
        .ok_or_else(|| format!("unknown field {:?}", field_name))?;
    let v = v.ok_or_else(|| "value does not match field type".to_string())?;
    match ftype {
        FieldType::Uint64 => match v {
            Value::Number(n) => {
                if let Some(u) = n.as_u64() {
                    Ok(QValue::Uint64(u))
                } else if let Some(f) = n.as_f64() {
                    // A JSON float is only a uint64 when it is
                    // exactly integral and in range; 1.5 used to
                    // truncate silently to 1.
                    if f < 0.0 {
                        Err("negative uint64".to_string())
                    } else if f.fract() != 0.0 || f >= 18446744073709551616.0 {
                        Err(format!("{} is not a uint64", f))
                    } else {
                        Ok(QValue::Uint64(f as u64))
                    }
                } else {
                    Err("value does not match field type".to_string())
                }
            }
            Value::String(s) => s
                .parse::<u64>()
                .map(QValue::Uint64)
                .map_err(|e| e.to_string()),
            _ => Err("value does not match field type".to_string()),
        },
        FieldType::Int64 => match v {
            Value::Number(n) => {
                if let Some(i) = n.as_i64() {
                    Ok(QValue::Int64(i))
                } else if let Some(f) = n.as_f64() {
                    if f.fract() != 0.0
                        || f < -9223372036854775808.0
                        || f >= 9223372036854775808.0
                    {
                        Err(format!("{} is not an int64", f))
                    } else {
                        Ok(QValue::Int64(f as i64))
                    }
                } else {
                    Err("value does not match field type".to_string())
                }
            }
            Value::String(s) => s
                .parse::<i64>()
                .map(QValue::Int64)
                .map_err(|e| e.to_string()),
            _ => Err("value does not match field type".to_string()),
        },
        FieldType::String => match v {
            Value::String(s) => Ok(QValue::String(s.clone())),
            Value::Number(n) => Ok(QValue::String(n.to_string())),
            _ => Err("value does not match field type".to_string()),
        },
        FieldType::Bytes => to_bytes(Some(v)).map(QValue::Bytes),
    }
}

fn run_insert(d: &DB, a: &Map<String, Value>) -> Value {
    let schema = match parse_schema(a) {
        Ok(s) => s,
        Err(e) => return fail_res(&e),
    };
    let rows = match a.get("rows").and_then(|v| v.as_array()) {
        Some(r) => r,
        None => return fail_res("rows must be an array"),
    };
    if rows.is_empty() || rows.len() > MAX_INSERT_ROWS {
        return fail_res(&format!(
            "rows must hold between 1 and {} rows",
            MAX_INSERT_ROWS
        ));
    }
    // Encode every row before writing anything, then commit the
    // batch as one transaction: a bad row late in the batch used
    // to leave the earlier rows written with no way to tell how
    // far it got. Now the batch lands whole or not at all.
    let mut encoded: Vec<(Vec<u8>, Vec<u8>)> = Vec::with_capacity(rows.len());
    for (idx, rm) in rows.iter().enumerate() {
        let Some(row) = rm.as_object() else {
            return fail_res(&format!("row {}: expected object", idx));
        };
        let mut tu = Tuple::new();
        for f in &schema.fields {
            let Some(v) = row.get(&f.name) else {
                return fail_res(&format!("row {}: missing field {:?}", idx, f.name));
            };
            let cv = match coerce(&schema, &f.name, Some(v)) {
                Ok(c) => c,
                Err(e) => return fail_res(&format!("row {} field {}: {}", idx, f.name, e)),
            };
            tu.insert(f.name.clone(), cv);
        }
        let k = match schema.encode_key(&tu) {
            Ok(k) => k,
            Err(e) => return fail_res(&format!("row {}: encode key: {}", idx, e)),
        };
        let v = match schema.encode_value(&tu) {
            Ok(v) => v,
            Err(e) => return fail_res(&format!("row {}: encode value: {}", idx, e)),
        };
        encoded.push((k, v));
    }
    let written = encoded.len();
    let t = d.new_txn();
    for (k, v) in &encoded {
        if let Err(e) = t.set(k, v) {
            let _ = t.rollback();
            return fail_res(&format!("insert: {}", e));
        }
    }
    if let Err(e) = t.commit() {
        return fail_res(&format!("insert: {}", e));
    }
    text_res(json!({ "ok": true, "written": written }))
}

fn run_query(d: &DB, a: &Map<String, Value>) -> Value {
    let schema = match parse_schema(a) {
        Ok(s) => s,
        Err(e) => return fail_res(&e),
    };
    let empty_vec = Vec::new();
    let pms = a
        .get("predicates")
        .and_then(|v| v.as_array())
        .unwrap_or(&empty_vec);
    let mut preds = Vec::with_capacity(pms.len());
    for pm in pms {
        let Some(p) = pm.as_object() else {
            return fail_res("predicate must be an object");
        };
        let pf = p
            .get("field")
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let po = p.get("op").and_then(|v| v.as_str()).unwrap_or("");
        let op = match po {
            "eq" => Op::Eq,
            "ne" => Op::Ne,
            "gt" => Op::Gt,
            "ge" => Op::Ge,
            "lt" => Op::Lt,
            "le" => Op::Le,
            _ => return fail_res(&format!("unknown op {:?}", po)),
        };
        let val = match coerce(&schema, &pf, p.get("value")) {
            Ok(v) => v,
            Err(e) => return fail_res(&format!("predicate {}: {}", pf, e)),
        };
        preds.push(Predicate {
            field: pf,
            op,
            value: val,
        });
    }
    let limit = match parse_limit(a) {
        Ok(n) => n,
        Err(e) => return fail_res(&e),
    };
    let plan = match compile(schema, &preds) {
        Ok(pl) => pl,
        Err(e) => return fail_res(&format!("compile: {}", e)),
    };
    let (rows, truncated) = match plan.run_limit(d, limit) {
        Ok(r) => r,
        Err(e) => return fail_res(&format!("query: {}", e)),
    };
    let mut out = Vec::with_capacity(rows.len());
    for t in rows {
        let mut r = Map::new();
        for (k, v) in t {
            let jv = match v {
                QValue::Uint64(u) => json!(u),
                QValue::Int64(i) => json!(i),
                QValue::String(s) => json!(s),
                QValue::Bytes(b) => json!(BASE64_STD.encode(&b)),
            };
            r.insert(k, jv);
        }
        out.push(Value::Object(r));
    }
    text_res(json!({ "count": out.len(), "rows": out, "truncated": truncated }))
}

struct LazyStore {
    dir: PathBuf,
    nosync: bool,
    profile: String,
    enc_cfg: Option<Arc<EncryptionConfig>>,
    store: Option<DB>,
}

impl LazyStore {
    fn open(&mut self) -> Result<&DB, String> {
        if self.store.is_none() {
            // A failed open is not cached: the usual cause is
            // another process holding the directory lock, and
            // once it exits the next call must succeed without
            // restarting this server.
            let mut opts = Options {
                dir: self.dir.clone(),
                no_sync: self.nosync,
                encryption: self.enc_cfg.clone(),
                ..Default::default()
            };
            if !self.profile.is_empty() {
                opts.apply_profile_name(&self.profile)
                    .map_err(|e| e.to_string())?;
            }
            self.store = Some(DB::open(opts).map_err(|e| e.to_string())?);
        }
        Ok(self.store.as_ref().unwrap())
    }

    fn close(&mut self) {
        if let Some(db) = self.store.take() {
            let _ = db.close();
        }
    }
}

fn call_tool(
    store: &mut LazyStore,
    data_dir: &Path,
    enc_cfg: Option<&EncryptionConfig>,
    name: &str,
    args: Value,
) -> Value {
    let a = match args {
        Value::Object(m) => m,
        Value::Null => Map::new(),
        _ => return fail_res("bad arguments: expected object"),
    };

    if name == "verify" {
        let sts = match verify(data_dir, enc_cfg) {
            Ok(s) => s,
            Err(e) => return fail_res(&format!("verify: {}", e)),
        };
        let mut files = Vec::with_capacity(sts.len());
        let mut bad = 0usize;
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
        }
        return text_res(json!({ "ok": bad == 0, "bad": bad, "files": files }));
    }

    let d = match store.open() {
        Ok(db) => db,
        Err(e) => return fail_res(&format!("open: {}", e)),
    };

    match name {
        "put" => {
            let key = match to_bytes(a.get("key")) {
                Ok(k) => k,
                Err(e) => return fail_res(&e),
            };
            let val = match to_bytes(a.get("value")) {
                Ok(v) => v,
                Err(e) => return fail_res(&e),
            };
            if let Err(e) = d.put(&key, &val) {
                return fail_res(&format!("put: {}", e));
            }
            text_res(json!({ "ok": true, "key": b64able(&key) }))
        }
        "get" => {
            let key = match to_bytes(a.get("key")) {
                Ok(k) => k,
                Err(e) => return fail_res(&e),
            };
            match d.get(&key) {
                Ok(v) => text_res(json!({ "found": true, "key": b64able(&key), "value": b64able(&v) })),
                Err(FazeError::NotFound) => {
                    text_res(json!({ "found": false, "key": b64able(&key) }))
                }
                Err(e) => fail_res(&format!("get: {}", e)),
            }
        }
        "delete" => {
            let key = match to_bytes(a.get("key")) {
                Ok(k) => k,
                Err(e) => return fail_res(&e),
            };
            if let Err(e) = d.delete(&key) {
                return fail_res(&format!("delete: {}", e));
            }
            text_res(json!({ "ok": true, "key": b64able(&key) }))
        }
        "scan" => {
            let start = match a.get("start") {
                Some(v) if !v.is_null() => match to_bytes(Some(v)) {
                    Ok(b) => Some(b),
                    Err(e) => return fail_res(&e),
                },
                _ => None,
            };
            let end = match a.get("end") {
                Some(v) if !v.is_null() => match to_bytes(Some(v)) {
                    Ok(b) => Some(b),
                    Err(e) => return fail_res(&e),
                },
                _ => None,
            };
            let limit = match parse_limit(&a) {
                Ok(n) => n,
                Err(e) => return fail_res(&e),
            };
            // Iterate with the limit applied as we go: the old
            // code scanned the whole range into memory and then
            // truncated, so limit bounded nothing.
            // Inclusive end, as scan has always behaved here:
            // iterate from start and stop past end.
            let mut it = d.new_iterator(start.as_deref(), None);
            let mut entries: Vec<Value> = Vec::with_capacity(limit.min(1024));
            let mut truncated = false;
            while it.next() {
                let Some(e) = it.entry() else { break };
                if let Some(ref end) = end {
                    if e.key > end.as_slice() {
                        break;
                    }
                }
                if entries.len() >= limit {
                    truncated = true;
                    break;
                }
                entries.push(json!({ "key": b64able(e.key), "value": b64able(e.value) }));
            }
            if let Some(e) = it.take_err() {
                return fail_res(&format!("scan: {}", e));
            }
            text_res(json!({ "count": entries.len(), "entries": entries, "truncated": truncated }))
        }
        "stats" => {
            let st = d.stats();
            let levels: Vec<Value> = st
                .levels
                .iter()
                .map(|l| json!({ "level": l.level, "files": l.files, "bytes": l.bytes }))
                .collect();
            text_res(json!({
                "levels": levels,
                "wal_bytes": st.wal_bytes,
                "memtable_bytes": st.memtable_bytes,
                "visible_seq": st.visible_seq,
                "flush_failures": st.flush_failures,
                "compaction_failures": st.compaction_failures,
                "last_flush_error": st.last_flush_error,
                "last_compaction_error": st.last_compaction_error,
            }))
        }
        "insert" => run_insert(d, &a),
        "query" => run_query(d, &a),
        _ => fail_res(&format!("unknown tool {:?}", name)),
    }
}

enum LineRead {
    Eof,
    TooLong,
    Line(Vec<u8>),
}

/// Read one newline-terminated line, bounded. read_line on an
/// unbounded stdin lets a single line allocate without limit; a
/// line past the cap is drained to its newline (in bounded
/// chunks) and reported, so the next request still parses.
fn read_line_capped<R: BufRead>(reader: &mut R, cap: usize) -> LineRead {
    let mut buf: Vec<u8> = Vec::new();
    loop {
        let chunk = match reader.fill_buf() {
            Ok(c) => c,
            Err(_) => return LineRead::Eof,
        };
        if chunk.is_empty() {
            return if buf.is_empty() {
                LineRead::Eof
            } else {
                LineRead::Line(buf)
            };
        }
        match chunk.iter().position(|&b| b == b'\n') {
            Some(pos) => {
                if buf.len() + pos + 1 > cap {
                    reader.consume(pos + 1);
                    return LineRead::TooLong;
                }
                buf.extend_from_slice(&chunk[..=pos]);
                reader.consume(pos + 1);
                return LineRead::Line(buf);
            }
            None => {
                let take = chunk.len();
                if buf.len() + take > cap {
                    // Drain the rest of the line without storing it.
                    reader.consume(take);
                    loop {
                        let chunk = match reader.fill_buf() {
                            Ok(c) => c,
                            Err(_) => return LineRead::TooLong,
                        };
                        if chunk.is_empty() {
                            return LineRead::TooLong;
                        }
                        match chunk.iter().position(|&b| b == b'\n') {
                            Some(pos) => {
                                reader.consume(pos + 1);
                                return LineRead::TooLong;
                            }
                            None => {
                                let n = chunk.len();
                                reader.consume(n);
                            }
                        }
                    }
                }
                buf.extend_from_slice(chunk);
                reader.consume(take);
            }
        }
    }
}

fn trim_ascii(mut b: &[u8]) -> &[u8] {
    while let Some((&first, rest)) = b.split_first() {
        if first.is_ascii_whitespace() {
            b = rest;
        } else {
            break;
        }
    }
    while let Some((&last, rest)) = b.split_last() {
        if last.is_ascii_whitespace() {
            b = rest;
        } else {
            break;
        }
    }
    b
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
            eprintln!("faze-mcp: {}", e);
            process::exit(2);
        }
    };
    let data_dir = PathBuf::from(&flags.dir);
    let mut store = LazyStore {
        dir: data_dir.clone(),
        nosync: flags.nosync,
        profile: flags.profile,
        enc_cfg: enc_cfg.clone(),
        store: None,
    };

    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::with_capacity(1 << 20, stdin.lock());
    let mut out = BufWriter::new(stdout.lock());

    loop {
        let line = match read_line_capped(&mut reader, MAX_LINE_BYTES) {
            LineRead::Eof => break,
            LineRead::TooLong => {
                write_err(&mut out, &Value::Null, -32700, "parse error: line too long");
                continue;
            }
            LineRead::Line(bytes) => bytes,
        };
        let trimmed = trim_ascii(&line);
        if trimmed.is_empty() {
            continue;
        }
        let req: RpcReq = match serde_json::from_slice::<RpcReq>(trimmed) {
            Ok(r) if !r.method.is_empty() => r,
            _ => {
                write_err(&mut out, &Value::Null, -32700, "parse error");
                continue;
            }
        };
        if req.method == "notifications/initialized" || req.method == "initialized" {
            continue;
        }
        let Some(id) = req.id else {
            continue;
        };

        match req.method.as_str() {
            "initialize" => {
                let proto = req
                    .params
                    .get("protocolVersion")
                    .and_then(|v| v.as_str())
                    .filter(|s| !s.is_empty())
                    .unwrap_or("2024-11-05");
                write_result(
                    &mut out,
                    &id,
                    &json!({
                        "protocolVersion": proto,
                        "capabilities": { "tools": {} },
                        "serverInfo": { "name": "faze", "version": VERSION },
                    }),
                );
            }
            "ping" => {
                write_result(&mut out, &id, &json!({}));
            }
            "tools/list" => {
                write_result(&mut out, &id, &json!({ "tools": tools_list() }));
            }
            "tools/call" => {
                let Some(tool_name) = req.params.get("name").and_then(|v| v.as_str()) else {
                    write_err(&mut out, &id, -32602, "bad params");
                    continue;
                };
                let args = req
                    .params
                    .get("arguments")
                    .cloned()
                    .unwrap_or(Value::Null);
                let res = call_tool(
                    &mut store,
                    &data_dir,
                    enc_cfg.as_deref(),
                    tool_name,
                    args,
                );
                write_result(&mut out, &id, &res);
            }
            other => {
                write_err(&mut out, &id, -32601, &format!("method not found: {}", other));
            }
        }
    }

    let _ = out.flush();
    store.close();
}
