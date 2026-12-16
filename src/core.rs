use std::cmp::Ordering;
use std::fmt;
use std::io;

pub const KIND_PUT: u8 = 1;
pub const KIND_TOMB: u8 = 2;
pub const KIND_VPUT: u8 = 3;

/// Largest WAL record payload replay will accept. The on-disk length
/// field is u32, but replay treats anything past this as a torn or
/// corrupt tail, so writes must stay within it or they would be
/// acknowledged and then silently dropped on recovery. For an
/// encrypted WAL the sealed payload (plaintext plus nonce and tag)
/// is what replay measures.
pub(crate) const MAX_WAL_RECORD_PAYLOAD: usize = 1 << 30;

/// Nonce plus tag bytes added to every sealed unit. Must match
/// encrypt::NONCE_LEN + encrypt::TAG_LEN.
pub(crate) const SEALED_OVERHEAD: usize = 28;

/// Per-entry WAL payload bytes besides key and stored value:
/// kind (1) + key length (4) + value length (4) + write time (8).
pub(crate) const WAL_ENTRY_OVERHEAD: usize = 17;

/// Validate one entry's lengths against every u32 length field it
/// will pass through (WAL key/value lengths, memtable node lengths
/// and slab offsets, the vlog frame length and pointer length for a
/// separated value, the SST block length). Returns the entry's WAL
/// payload contribution. `stored_value_len` is what the WAL,
/// memtable, and SST actually carry: the value itself, or 16 for a
/// value-log pointer when `separated` is set. Lengths are taken as
/// numbers, not slices, so boundary checks need no giant allocation.
pub(crate) fn validate_entry_lengths(
    key_len: usize,
    value_len: usize,
    kind: u8,
    separated: bool,
    encrypted: bool,
) -> Result<usize> {
    let stored_value_len = if separated { 16 } else { value_len };
    match kind {
        KIND_PUT => {}
        KIND_TOMB => {
            if value_len != 0 {
                return Err(FazeError::Other(
                    "faze: tombstone entry must carry an empty value".into(),
                ));
            }
        }
        KIND_VPUT => {
            if value_len != 16 {
                return Err(FazeError::Other(
                    "faze: value-log entry must carry a 16 byte pointer".into(),
                ));
            }
        }
        other => {
            return Err(FazeError::Other(format!(
                "faze: unknown entry kind {}",
                other
            )));
        }
    }
    if key_len > u32::MAX as usize {
        return Err(FazeError::Other(format!(
            "faze: key of {} bytes exceeds the {} byte limit",
            key_len,
            u32::MAX
        )));
    }
    if separated {
        // The pointer length field and the vlog frame length field
        // are both u32; an encrypted frame also carries the seal
        // overhead inside its length.
        let limit = u32::MAX as usize - if encrypted { SEALED_OVERHEAD } else { 0 };
        if value_len > limit {
            return Err(FazeError::Other(format!(
                "faze: value of {} bytes exceeds the {} byte limit for value-log storage",
                value_len, limit
            )));
        }
    } else if value_len > u32::MAX as usize {
        return Err(FazeError::Other(format!(
            "faze: value of {} bytes exceeds the {} byte limit",
            value_len,
            u32::MAX
        )));
    }
    // The memtable stores key and stored value in one slab addressed
    // by u32 offsets, so their sum must fit too.
    if key_len + stored_value_len > u32::MAX as usize {
        return Err(FazeError::Other(format!(
            "faze: key and value of {} + {} bytes exceed the {} byte combined limit",
            key_len,
            stored_value_len,
            u32::MAX
        )));
    }
    Ok(WAL_ENTRY_OVERHEAD + key_len + stored_value_len)
}

/// Validate a whole WAL record: entry count (the count shares its
/// u32 with the v4 flag bit) and total payload against the replay
/// cap. `entries_payload` is the sum of validate_entry_lengths
/// contributions.
pub(crate) fn validate_record_lengths(
    entry_count: usize,
    entries_payload: usize,
    encrypted: bool,
) -> Result<()> {
    if entry_count >= (1usize << 31) {
        return Err(FazeError::Other(format!(
            "faze: batch of {} entries exceeds the {} entry limit",
            entry_count,
            (1usize << 31) - 1
        )));
    }
    let payload = 12usize
        .checked_add(entries_payload)
        .ok_or_else(|| FazeError::Other("faze: write batch is too large".into()))?;
    let sealed = payload + if encrypted { SEALED_OVERHEAD } else { 0 };
    if sealed > MAX_WAL_RECORD_PAYLOAD {
        return Err(FazeError::Other(format!(
            "faze: write of {} payload bytes exceeds the {} byte WAL record limit; split the batch or use smaller keys and values",
            payload, MAX_WAL_RECORD_PAYLOAD
        )));
    }
    Ok(())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Default)]
pub struct VLogPtr {
    pub fid: u32,
    pub off: u64,
    pub len: u32,
}

impl VLogPtr {
    #[inline]
    pub fn encode(self) -> [u8; 16] {
        let mut b = [0u8; 16];
        b[0..4].copy_from_slice(&self.fid.to_le_bytes());
        b[4..12].copy_from_slice(&self.off.to_le_bytes());
        b[12..16].copy_from_slice(&self.len.to_le_bytes());
        b
    }

    #[inline]
    pub fn parse(v: &[u8]) -> Option<Self> {
        if v.len() != 16 {
            return None;
        }
        Some(Self {
            fid: u32::from_le_bytes(v[0..4].try_into().unwrap()),
            off: u64::from_le_bytes(v[4..12].try_into().unwrap()),
            len: u32::from_le_bytes(v[12..16].try_into().unwrap()),
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Default)]
pub struct Entry {
    pub key: Vec<u8>,
    pub value: Vec<u8>,
    pub seq: u64,
    pub kind: u8,
    pub write_time: i64,
}

impl Entry {
    #[inline]
    pub fn is_tomb(&self) -> bool {
        self.kind == KIND_TOMB
    }

    #[inline]
    pub fn as_ref(&self) -> EntryRef<'_> {
        EntryRef {
            key: &self.key,
            value: &self.value,
            seq: self.seq,
            kind: self.kind,
            write_time: self.write_time,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EntryRef<'a> {
    pub key: &'a [u8],
    pub value: &'a [u8],
    pub seq: u64,
    pub kind: u8,
    pub write_time: i64,
}

impl<'a> EntryRef<'a> {
    #[inline]
    pub fn is_tomb(&self) -> bool {
        self.kind == KIND_TOMB
    }

    #[inline]
    pub fn to_owned(&self) -> Entry {
        Entry {
            key: self.key.to_vec(),
            value: self.value.to_vec(),
            seq: self.seq,
            kind: self.kind,
            write_time: self.write_time,
        }
    }
}

/// LSM total order: key asc, seq desc.
#[inline]
pub fn compare_key_seq(a_key: &[u8], a_seq: u64, b_key: &[u8], b_seq: u64) -> Ordering {
    match a_key.cmp(b_key) {
        Ordering::Equal => b_seq.cmp(&a_seq),
        ord => ord,
    }
}

#[derive(Debug)]
pub enum FazeError {
    NotFound,
    Conflict,
    Closed,
    Locked(String),
    Corrupt(String),
    Format(String),
    Encrypted(String),
    WrongKey(String),
    Busy,
    Io(io::Error),
    Other(String),
}

impl FazeError {
    pub fn is_not_found(&self) -> bool {
        matches!(self, FazeError::NotFound)
    }
    pub fn is_conflict(&self) -> bool {
        matches!(self, FazeError::Conflict)
    }
    pub fn is_closed(&self) -> bool {
        matches!(self, FazeError::Closed)
    }
    pub fn is_locked(&self) -> bool {
        matches!(self, FazeError::Locked(_))
    }
    pub fn is_corrupt(&self) -> bool {
        matches!(self, FazeError::Corrupt(_))
    }
    pub fn is_format(&self) -> bool {
        matches!(self, FazeError::Format(_))
    }
    pub fn is_encrypted(&self) -> bool {
        matches!(self, FazeError::Encrypted(_))
    }
    pub fn is_wrong_key(&self) -> bool {
        matches!(self, FazeError::WrongKey(_))
    }
    pub fn is_busy(&self) -> bool {
        matches!(self, FazeError::Busy)
    }
}

impl fmt::Display for FazeError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            FazeError::NotFound => write!(f, "faze: key not found"),
            FazeError::Conflict => write!(f, "faze: transaction conflict"),
            FazeError::Closed => write!(f, "faze: database closed"),
            FazeError::Locked(dir) => write!(f, "faze: {}: data directory locked by another process", dir),
            FazeError::Corrupt(msg) => write!(f, "corrupt data: {}", msg),
            FazeError::Format(msg) => write!(f, "data format not supported by this build: {}", msg),
            FazeError::Encrypted(msg) => write!(f, "data is encrypted; provide the encryption key: {}", msg),
            FazeError::WrongKey(msg) => write!(f, "wrong master key: {}", msg),
            FazeError::Busy => write!(f, "value log file busy"),
            FazeError::Io(e) => write!(f, "{}", e),
            FazeError::Other(msg) => write!(f, "{}", msg),
        }
    }
}

impl std::error::Error for FazeError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            FazeError::Io(e) => Some(e),
            _ => None,
        }
    }
}

impl From<io::Error> for FazeError {
    fn from(e: io::Error) -> Self {
        FazeError::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, FazeError>;
