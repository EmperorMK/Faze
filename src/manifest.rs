use std::collections::HashMap;
use std::fs;
use std::io::Write;
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::core::{FazeError, Result};
use crate::encrypt::{self, EncryptionConfig};
use crate::vlog::sync_dir;

pub const MANIFEST_VERSION: i32 = 1;
pub const MANIFEST_NAME: &str = "MANIFEST";

fn de_levels<'de, D>(deserializer: D) -> std::result::Result<Vec<Vec<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<Vec<Option<Vec<String>>>> = Option::deserialize(deserializer)?;
    Ok(opt
        .unwrap_or_default()
        .into_iter()
        .map(|lvl| lvl.unwrap_or_default())
        .collect())
}

fn de_vlog_live<'de, D>(deserializer: D) -> std::result::Result<HashMap<String, i64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt: Option<HashMap<String, i64>> = Option::deserialize(deserializer)?;
    Ok(opt.unwrap_or_default())
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Manifest {
    pub version: i32,
    pub next_file_id: u64,
    #[serde(default, deserialize_with = "de_levels")]
    pub levels: Vec<Vec<String>>,
    pub max_seq: u64,
    #[serde(default, deserialize_with = "de_vlog_live", skip_serializing_if = "HashMap::is_empty")]
    pub vlog_live: HashMap<String, i64>,
}

impl Default for Manifest {
    fn default() -> Self {
        Self {
            version: MANIFEST_VERSION,
            next_file_id: 0,
            levels: vec![Vec::new()],
            max_seq: 0,
            vlog_live: HashMap::new(),
        }
    }
}

pub fn read_manifest(dir: &Path, cfg: Option<&EncryptionConfig>) -> Result<Manifest> {
    let path = dir.join(MANIFEST_NAME);
    let mut b = match fs::read(&path) {
        Ok(data) => data,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Manifest::default()),
        Err(e) => return Err(e.into()),
    };

    if encrypt::is_encrypted(&b) {
        let c = cfg.ok_or_else(|| FazeError::Encrypted(MANIFEST_NAME.to_string()))?;
        let hl = encrypt::header_len(&b)
            .map_err(|e| prefix_err(MANIFEST_NAME, e))?;
        let fc = c
            .open_file(&b[..hl], encrypt::SCOPE_MANIFEST)
            .map_err(|e| prefix_err(MANIFEST_NAME, e))?;
        b = fc
            .open(&b[hl..], &[])
            .map_err(|e| prefix_err(MANIFEST_NAME, e))?;
    }

    let mut m: Manifest = serde_json::from_slice(&b).map_err(|e| {
        if e.is_syntax() || e.is_eof() {
            FazeError::Corrupt(format!("{}: {}", MANIFEST_NAME, e))
        } else {
            FazeError::Other(format!("{}: {}", MANIFEST_NAME, e))
        }
    })?;

    if m.version > MANIFEST_VERSION {
        return Err(FazeError::Format(format!(
            "faze: manifest format version {} is newer than this build ({})",
            m.version, MANIFEST_VERSION
        )));
    }
    if m.version != MANIFEST_VERSION {
        return Err(FazeError::Other(format!(
            "faze: manifest version {} invalid",
            m.version
        )));
    }
    if m.levels.is_empty() {
        m.levels.push(Vec::new());
    }
    Ok(m)
}

pub fn write_manifest(dir: &Path, m: &Manifest, cfg: Option<&EncryptionConfig>) -> Result<()> {
    let mut b = serde_json::to_vec(m)
        .map_err(|e| FazeError::Other(format!("manifest marshal: {}", e)))?;
    if let Some(c) = cfg {
        let (fc, mut hdr) = c.new_file(encrypt::SCOPE_MANIFEST)?;
        let blob = fc.seal(&b, &[]);
        hdr.extend_from_slice(&blob);
        b = hdr;
    }
    let tmp = dir.join(format!("{}.tmp", MANIFEST_NAME));
    {
        // Fsync the tmp file's contents before the rename: syncing only the
        // directory afterwards can leave a renamed MANIFEST whose data never
        // landed (zero-length or torn) after power loss.
        let mut f = fs::File::create(&tmp)?;
        f.write_all(&b)?;
        f.sync_all()?;
    }
    fs::rename(&tmp, dir.join(MANIFEST_NAME))?;
    sync_dir(dir)
}

fn prefix_err(name: &str, e: FazeError) -> FazeError {
    match e {
        FazeError::Encrypted(m) => FazeError::Encrypted(format!("{}: {}", name, m)),
        FazeError::WrongKey(m) => FazeError::WrongKey(format!("{}: {}", name, m)),
        FazeError::Corrupt(m) => FazeError::Corrupt(format!("{}: {}", name, m)),
        other => other,
    }
}
