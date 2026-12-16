use std::collections::HashMap;
use std::fmt;

use crate::core::{FazeError, Result};
use crate::db::DB;
use crate::sst::{decode_uvarint, encode_uvarint};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FieldType {
    Uint64,
    Int64,
    String,
    Bytes,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    pub field_type: FieldType,
    pub in_key: bool,
}

#[derive(Clone, Debug)]
pub struct Schema {
    pub table: String,
    pub fields: Vec<Field>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Uint64(u64),
    Int64(i64),
    String(String),
    Bytes(Vec<u8>),
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Uint64(v) => write!(f, "{}", v),
            Value::Int64(v) => write!(f, "{}", v),
            Value::String(s) => write!(f, "{}", s),
            Value::Bytes(b) => write!(f, "{:?}", b),
        }
    }
}

pub type Tuple = HashMap<String, Value>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
    Ne,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Predicate {
    pub field: String,
    pub op: Op,
    pub value: Value,
}

const TERMINATOR: u8 = 0x00;

impl Schema {
    fn field(&self, name: &str) -> Option<&Field> {
        self.fields.iter().find(|f| f.name == name)
    }

    fn key_fields(&self) -> Vec<&Field> {
        self.fields.iter().filter(|f| f.in_key).collect()
    }

    fn table_prefix(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.table.len() + 1);
        out.extend_from_slice(self.table.as_bytes());
        out.push(TERMINATOR);
        out
    }

    pub fn encode_key(&self, t: &Tuple) -> Result<Vec<u8>> {
        let mut dst = self.table_prefix();
        for f in self.key_fields() {
            let v = t.get(&f.name).ok_or_else(|| {
                FazeError::Other(format!("query: missing key field {}", f.name))
            })?;
            append_field(&mut dst, f, v)?;
        }
        Ok(dst)
    }

    pub fn encode_value(&self, t: &Tuple) -> Result<Vec<u8>> {
        let mut dst = Vec::new();
        for f in &self.fields {
            if f.in_key {
                continue;
            }
            let v = t
                .get(&f.name)
                .ok_or_else(|| FazeError::Other(format!("query: missing field {}", f.name)))?;
            append_value_field(&mut dst, f, v)?;
        }
        Ok(dst)
    }

    pub fn decode_key(&self, key: &[u8]) -> Result<Tuple> {
        let pref = self.table_prefix();
        if !key.starts_with(&pref) {
            return Err(FazeError::Corrupt("query: key prefix mismatch".into()));
        }
        let mut body = &key[pref.len()..];
        let mut t = Tuple::new();
        for f in self.key_fields() {
            match f.field_type {
                FieldType::Uint64 => {
                    if body.len() < 8 {
                        return Err(FazeError::Corrupt("query: short uint64 key".into()));
                    }
                    let v = u64::from_be_bytes(body[0..8].try_into().unwrap());
                    t.insert(f.name.clone(), Value::Uint64(v));
                    body = &body[8..];
                }
                FieldType::Int64 => {
                    if body.len() < 8 {
                        return Err(FazeError::Corrupt("query: short int64 key".into()));
                    }
                    let raw = u64::from_be_bytes(body[0..8].try_into().unwrap()) ^ (1u64 << 63);
                    t.insert(f.name.clone(), Value::Int64(raw as i64));
                    body = &body[8..];
                }
                FieldType::String | FieldType::Bytes => {
                    let pos = body
                        .iter()
                        .position(|&b| b == TERMINATOR)
                        .ok_or_else(|| FazeError::Corrupt("query: missing key terminator".into()))?;
                    let slice = &body[..pos];
                    if f.field_type == FieldType::String {
                        let s = String::from_utf8(slice.to_vec())
                            .map_err(|_| FazeError::Corrupt("query: invalid utf8".into()))?;
                        t.insert(f.name.clone(), Value::String(s));
                    } else {
                        t.insert(f.name.clone(), Value::Bytes(slice.to_vec()));
                    }
                    body = &body[pos + 1..];
                }
            }
        }
        if !body.is_empty() {
            return Err(FazeError::Corrupt("query: trailing bytes in key".into()));
        }
        Ok(t)
    }

    pub fn decode(&self, key: &[u8], mut value: &[u8]) -> Result<Tuple> {
        let mut t = self.decode_key(key)?;
        for f in &self.fields {
            if f.in_key {
                continue;
            }
            match f.field_type {
                FieldType::Uint64 => {
                    if value.len() < 8 {
                        return Err(FazeError::Corrupt("query: short uint64 value".into()));
                    }
                    let v = u64::from_be_bytes(value[0..8].try_into().unwrap());
                    t.insert(f.name.clone(), Value::Uint64(v));
                    value = &value[8..];
                }
                FieldType::Int64 => {
                    if value.len() < 8 {
                        return Err(FazeError::Corrupt("query: short int64 value".into()));
                    }
                    let raw = u64::from_be_bytes(value[0..8].try_into().unwrap()) ^ (1u64 << 63);
                    t.insert(f.name.clone(), Value::Int64(raw as i64));
                    value = &value[8..];
                }
                FieldType::String | FieldType::Bytes => {
                    let (n, m) = decode_uvarint(value)
                        .ok_or_else(|| FazeError::Corrupt("query: bad uvarint value".into()))?;
                    // Only the canonical (minimal) uvarint encoding
                    // the encoder writes is accepted; an overlong
                    // form is a malformed row, not an alternate
                    // spelling of the same length.
                    let mut canon = Vec::new();
                    encode_uvarint(&mut canon, n);
                    if canon.len() != m {
                        return Err(FazeError::Corrupt(
                            "query: non-canonical uvarint value".into(),
                        ));
                    }
                    let n_u = usize::try_from(n)
                        .map_err(|_| FazeError::Corrupt("query: value field too large".into()))?;
                    if value.len() - m < n_u {
                        return Err(FazeError::Corrupt("query: truncated value field".into()));
                    }
                    let raw = &value[m..m + n_u];
                    if f.field_type == FieldType::String {
                        let s = String::from_utf8(raw.to_vec())
                            .map_err(|_| FazeError::Corrupt("query: invalid utf8".into()))?;
                        t.insert(f.name.clone(), Value::String(s));
                    } else {
                        t.insert(f.name.clone(), Value::Bytes(raw.to_vec()));
                    }
                    value = &value[m + n_u..];
                }
            }
        }
        if !value.is_empty() {
            return Err(FazeError::Corrupt("query: trailing bytes in value".into()));
        }
        Ok(t)
    }
}

fn append_field(dst: &mut Vec<u8>, f: &Field, v: &Value) -> Result<()> {
    match (f.field_type, v) {
        (FieldType::Uint64, Value::Uint64(x)) => {
            dst.extend_from_slice(&x.to_be_bytes());
            Ok(())
        }
        (FieldType::Uint64, _) => Err(FazeError::Other(format!("query: field {} wants uint64", f.name))),
        (FieldType::Int64, Value::Int64(x)) => {
            dst.extend_from_slice(&((*x as u64) ^ (1u64 << 63)).to_be_bytes());
            Ok(())
        }
        (FieldType::Int64, _) => Err(FazeError::Other(format!("query: field {} wants int64", f.name))),
        (FieldType::String, Value::String(x)) => {
            if x.as_bytes().contains(&TERMINATOR) {
                return Err(FazeError::Other(format!(
                    "query: field {}: NUL not allowed in key strings",
                    f.name
                )));
            }
            dst.extend_from_slice(x.as_bytes());
            dst.push(TERMINATOR);
            Ok(())
        }
        (FieldType::String, _) => Err(FazeError::Other(format!("query: field {} wants string", f.name))),
        (FieldType::Bytes, Value::Bytes(x)) => {
            if x.contains(&TERMINATOR) {
                return Err(FazeError::Other(format!(
                    "query: field {}: NUL not allowed in key bytes",
                    f.name
                )));
            }
            dst.extend_from_slice(x);
            dst.push(TERMINATOR);
            Ok(())
        }
        (FieldType::Bytes, _) => Err(FazeError::Other(format!("query: field {} wants []byte", f.name))),
    }
}

fn append_value_field(dst: &mut Vec<u8>, f: &Field, v: &Value) -> Result<()> {
    match (f.field_type, v) {
        (FieldType::Uint64, _) | (FieldType::Int64, _) => append_field(dst, f, v),
        (FieldType::String, Value::String(x)) => {
            encode_uvarint(dst, x.len() as u64);
            dst.extend_from_slice(x.as_bytes());
            Ok(())
        }
        (FieldType::String, _) => Err(FazeError::Other(format!("query: field {} wants string", f.name))),
        (FieldType::Bytes, Value::Bytes(x)) => {
            encode_uvarint(dst, x.len() as u64);
            dst.extend_from_slice(x);
            Ok(())
        }
        (FieldType::Bytes, _) => Err(FazeError::Other(format!("query: field {} wants []byte", f.name))),
    }
}

fn check_type(f: &Field, v: &Value) -> Result<()> {
    match (f.field_type, v) {
        (FieldType::Uint64, Value::Uint64(_))
        | (FieldType::Int64, Value::Int64(_))
        | (FieldType::String, Value::String(_))
        | (FieldType::Bytes, Value::Bytes(_)) => Ok(()),
        (FieldType::Uint64, _) => Err(FazeError::Other(format!("query: field {} wants uint64", f.name))),
        (FieldType::Int64, _) => Err(FazeError::Other(format!("query: field {} wants int64", f.name))),
        (FieldType::String, _) => Err(FazeError::Other(format!("query: field {} wants string", f.name))),
        (FieldType::Bytes, _) => Err(FazeError::Other(format!("query: field {} wants []byte", f.name))),
    }
}

fn successor(p: &[u8]) -> Option<Vec<u8>> {
    let mut out = p.to_vec();
    for i in (0..out.len()).rev() {
        if out[i] < 0xff {
            out[i] += 1;
            out.truncate(i + 1);
            return Some(out);
        }
    }
    None
}

fn cmp_ord<T: Ord>(op: Op, a: &T, b: &T) -> bool {
    match op {
        Op::Eq => a == b,
        Op::Lt => a < b,
        Op::Le => a <= b,
        Op::Gt => a > b,
        Op::Ge => a >= b,
        Op::Ne => a != b,
    }
}

fn eval_pred(t: &Tuple, p: &Predicate) -> bool {
    let Some(v) = t.get(&p.field) else {
        return false;
    };
    match (v, &p.value) {
        (Value::Uint64(a), Value::Uint64(b)) => cmp_ord(p.op, a, b),
        (Value::Int64(a), Value::Int64(b)) => cmp_ord(p.op, a, b),
        (Value::String(a), Value::String(b)) => cmp_ord(p.op, a, b),
        (Value::Bytes(a), Value::Bytes(b)) => cmp_ord(p.op, a, b),
        _ => false,
    }
}

pub struct Plan {
    schema: Schema,
    start: Vec<u8>,
    end_excl: Option<Vec<u8>>,
    resid: Vec<Predicate>,
    descr: String,
    point: bool,
}

impl Plan {
    pub fn describe(&self) -> &str {
        &self.descr
    }

    pub fn run(&self, d: &DB) -> Result<Vec<Tuple>> {
        Ok(self.run_limit(d, usize::MAX)?.0)
    }

    /// Like run, but stops after `limit` matching rows instead of
    /// materializing every match and truncating afterwards. The
    /// bool reports whether at least one more match existed past
    /// the limit. Iteration is over the plan's key range with the
    /// half-open iterator, so a small limit on a huge table reads
    /// only until the limit is met (plus one row to detect
    /// truncation), however many rows the table holds.
    pub fn run_limit(&self, d: &DB, limit: usize) -> Result<(Vec<Tuple>, bool)> {
        if self.point {
            // Every key field is equality-pinned, so the plan is
            // one exact get; residual predicates (on value fields,
            // or extra predicates on a pinned key field) are
            // evaluated against that single row instead of forcing
            // a range scan. A malformed row at the exact key is an
            // error, not a miss: the caller asked for that row.
            match d.get(&self.start) {
                Ok(v) => {
                    let t = self.schema.decode(&self.start, &v)?;
                    if !self.resid.iter().all(|pr| eval_pred(&t, pr)) {
                        return Ok((Vec::new(), false));
                    }
                    if limit == 0 {
                        return Ok((Vec::new(), true));
                    }
                    return Ok((vec![t], false));
                }
                Err(FazeError::NotFound) => return Ok((Vec::new(), false)),
                Err(e) => return Err(e),
            }
        }
        let mut it = d.new_iterator(Some(&self.start), self.end_excl.as_deref());
        let mut out = Vec::with_capacity(limit.min(1024));
        let mut truncated = false;
        while it.next() {
            let e = match it.entry() {
                Some(e) => e,
                None => break,
            };
            // A row under the table prefix that does not decode
            // against the schema (a raw put, a row from another
            // schema version) is skipped, not fatal to the whole
            // query; engine-level corruption still surfaces via
            // the iterator error below. Skipped rows do not count
            // against the limit.
            let t = match self.schema.decode(e.key, e.value) {
                Ok(t) => t,
                Err(_) => continue,
            };
            if self.resid.iter().all(|pr| eval_pred(&t, pr)) {
                if out.len() >= limit {
                    truncated = true;
                    break;
                }
                out.push(t);
            }
        }
        if let Some(e) = it.take_err() {
            return Err(e);
        }
        Ok((out, truncated))
    }
}

pub fn compile(s: Schema, preds: &[Predicate]) -> Result<Plan> {
    if s.table.as_bytes().contains(&TERMINATOR) {
        return Err(FazeError::Other("query: table name may not contain NUL".into()));
    }
    let mut by_name: HashMap<String, Vec<Predicate>> = HashMap::new();
    for p in preds {
        let f = s
            .field(&p.field)
            .ok_or_else(|| FazeError::Other(format!("query: unknown field {}", p.field)))?;
        check_type(f, &p.value)?;
        if let Some(existing) = by_name.get(&p.field) {
            for q in existing {
                if q.op == Op::Eq && p.op == Op::Eq && q.value != p.value {
                    return Err(FazeError::Other(format!(
                        "query: contradictory equalities on {}",
                        p.field
                    )));
                }
            }
        }
        by_name.entry(p.field.clone()).or_default().push(p.clone());
    }

    let mut prefix = s.table_prefix();
    let mut start: Option<Vec<u8>> = None;
    let mut end_excl: Option<Vec<u8>> = None;
    let mut resid: Vec<Predicate> = Vec::new();
    let mut descr = format!("scan {}", s.table);

    let mut bounded = false;
    let mut point = false;
    for f in s.key_fields() {
        let ps = by_name.get(&f.name).map(|v| v.as_slice()).unwrap_or(&[]);
        if let Some((eq_idx, eq_p)) = ps
            .iter()
            .enumerate()
            .find(|(_, p)| p.op == Op::Eq)
            .filter(|_| !bounded)
        {
            append_field(&mut prefix, f, &eq_p.value)?;
            descr.push_str(&format!(" {}={}", f.name, eq_p.value));
            // The equality pins this field in the seek prefix, but
            // any other predicate on the same field (a range check,
            // a ne, a duplicate eq) still has to hold: keep it as
            // a residual instead of dropping it.
            resid.extend(
                ps.iter()
                    .enumerate()
                    .filter(|(i, _)| *i != eq_idx)
                    .map(|(_, p)| p.clone()),
            );
            continue;
        }
        if !bounded {
            bounded = true;
            let mut lo: Option<Vec<u8>> = None;
            let mut hi: Option<Vec<u8>> = None;
            let mut lo_v: Option<u64> = None;
            let mut hi_v: Option<u64> = None;

            for p in ps {
                match p.op {
                    Op::Ge | Op::Gt | Op::Le | Op::Lt => match f.field_type {
                        FieldType::Uint64 => {
                            if let Value::Uint64(v) = p.value {
                                match p.op {
                                    Op::Ge => lo_v = Some(v),
                                    Op::Gt => {
                                        if v != u64::MAX {
                                            lo_v = Some(v + 1);
                                        }
                                    }
                                    Op::Le => hi_v = Some(v),
                                    Op::Lt => {
                                        if v != 0 {
                                            hi_v = Some(v - 1);
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                        FieldType::Int64 => {
                            if let Value::Int64(sv) = p.value {
                                let v = (sv as u64) ^ (1u64 << 63);
                                match p.op {
                                    Op::Ge => lo_v = Some(v),
                                    Op::Gt => {
                                        if sv != i64::MAX {
                                            lo_v = Some(v + 1);
                                        }
                                    }
                                    Op::Le => hi_v = Some(v),
                                    Op::Lt => {
                                        if sv != i64::MIN {
                                            hi_v = Some(v - 1);
                                        }
                                    }
                                    _ => {}
                                }
                            }
                        }
                        FieldType::String => {
                            if let Value::String(ref st) = p.value {
                                let mut b = st.as_bytes().to_vec();
                                b.push(TERMINATOR);
                                match p.op {
                                    Op::Ge | Op::Gt => lo = Some(b),
                                    Op::Le | Op::Lt => hi = Some(b),
                                    _ => {}
                                }
                            }
                        }
                        FieldType::Bytes => {
                            if let Value::Bytes(ref bt) = p.value {
                                let mut b = bt.clone();
                                b.push(TERMINATOR);
                                match p.op {
                                    Op::Ge | Op::Gt => lo = Some(b),
                                    Op::Le | Op::Lt => hi = Some(b),
                                    _ => {}
                                }
                            }
                        }
                    },
                    _ => {}
                }
            }

            let has_lo = lo.is_some() || lo_v.is_some();
            let has_hi = hi.is_some() || hi_v.is_some();
            match f.field_type {
                FieldType::Uint64 | FieldType::Int64 => {
                    if let Some(lv) = lo_v {
                        let mut s_buf = prefix.clone();
                        s_buf.extend_from_slice(&lv.to_be_bytes());
                        start = Some(s_buf);
                    }
                    if let Some(hv) = hi_v {
                        let mut ek = prefix.clone();
                        ek.extend_from_slice(&hv.to_be_bytes());
                        end_excl = successor(&ek);
                    }
                }
                FieldType::String | FieldType::Bytes => {
                    if let Some(lb) = lo {
                        let mut s_buf = prefix.clone();
                        s_buf.extend_from_slice(&lb);
                        start = Some(s_buf);
                    }
                    if let Some(hb) = hi {
                        let mut ek = prefix.clone();
                        ek.extend_from_slice(&hb);
                        end_excl = successor(&ek);
                    }
                }
            }
            if has_lo {
                descr.push_str(&format!(" lo[{}]", f.name));
            }
            if has_hi {
                descr.push_str(&format!(" hi[{}]", f.name));
            }
            if !has_lo && !has_hi {
                end_excl = successor(&prefix);
                descr.push_str(" prefix-scan");
            } else if !has_hi {
                end_excl = successor(&prefix);
            }
        }
        resid.extend_from_slice(ps);
    }

    if !bounded {
        end_excl = successor(&prefix);
        descr.push_str(" point");
        point = true;
    }
    let start = start.unwrap_or(prefix);
    if end_excl.is_none() {
        descr.push_str(" ..unbounded");
    }
    for f in &s.fields {
        if f.in_key {
            continue;
        }
        if let Some(ps) = by_name.get(&f.name) {
            resid.extend_from_slice(ps);
        }
    }
    resid.sort_by(|a, b| a.field.cmp(&b.field));
    if !resid.is_empty() {
        descr.push_str(&format!(" filter[{}]", resid.len()));
    }
    Ok(Plan {
        schema: s,
        start,
        end_excl,
        resid,
        descr,
        point,
    })
}
