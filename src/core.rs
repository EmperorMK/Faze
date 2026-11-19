use std::cmp::Ordering;
use std::fmt;
use std::io;

pub const KIND_PUT: u8 = 1;
pub const KIND_TOMB: u8 = 2;
pub const KIND_VPUT: u8 = 3;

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
