use std::collections::{BTreeSet, HashSet};
use std::fs;
use std::path::Path;

use crate::core::{FazeError, Result};
use crate::encrypt::EncryptionConfig;
use crate::manifest::{read_manifest, MANIFEST_NAME};
use crate::sst;
use crate::wal;

#[derive(Debug)]
pub struct FileStatus {
    pub name: String,
    pub kind: String,
    pub ok: bool,
    pub note: String,
    pub err: Option<FazeError>,
}

pub fn verify(dir: &Path, cfg: Option<&EncryptionConfig>) -> Result<Vec<FileStatus>> {
    let mut out = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut orphan: HashSet<String> = HashSet::new();

    let manifest_res = read_manifest(dir, cfg);
    let manifest_opt = match manifest_res {
        Ok(m) => {
            out.push(FileStatus {
                name: MANIFEST_NAME.to_string(),
                kind: "manifest".to_string(),
                ok: true,
                note: String::new(),
                err: None,
            });
            for files in &m.levels {
                for f in files {
                    seen.insert(f.clone());
                }
            }
            Some(m)
        }
        Err(e) => {
            out.push(FileStatus {
                name: MANIFEST_NAME.to_string(),
                kind: "manifest".to_string(),
                ok: false,
                note: String::new(),
                err: Some(e),
            });
            None
        }
    };

    let entries = match fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) => return Err(FazeError::Io(e)),
    };

    let mut names: BTreeSet<String> = BTreeSet::new();
    for entry in entries {
        let entry = entry?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.ends_with(".sst") {
            if !seen.contains(&name) {
                orphan.insert(name.clone());
                seen.insert(name.clone());
            }
            names.insert(name);
        }
    }

    if let Some(ref m) = manifest_opt {
        for files in &m.levels {
            for f in files {
                if fs::metadata(dir.join(f)).is_err() {
                    names.insert(f.clone());
                }
            }
        }
    }

    for name in names {
        let p = dir.join(&name);
        let mut st = FileStatus {
            name: name.clone(),
            kind: "sst".to_string(),
            ok: false,
            note: String::new(),
            err: None,
        };
        if let Err(e) = fs::metadata(&p) {
            st.err = Some(FazeError::Other(format!("listed in manifest: {}", e)));
        } else if let Err(e) = sst::verify_file(&p, cfg) {
            st.err = Some(e);
        } else {
            st.ok = true;
            if orphan.contains(&name) {
                st.note = "orphan (not in the manifest)".to_string();
            }
        }
        out.push(st);
    }

    let wal_path = wal::segment_path(dir);
    if fs::metadata(&wal_path).is_ok() {
        let wal_name = wal_path
            .file_name()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_else(|| "wal.log".to_string());
        let mut st = FileStatus {
            name: wal_name,
            kind: "wal".to_string(),
            ok: false,
            note: String::new(),
            err: None,
        };
        let size = wal::wal_size(&wal_path);
        match wal::replay(&wal_path, cfg) {
            Err(e) => {
                st.err = Some(e);
            }
            Ok((recs, good)) => {
                st.ok = true;
                if good < size {
                    st.note = format!(
                        "corrupt tail: {} of {} bytes replayable ({} records)",
                        good,
                        size,
                        recs.len()
                    );
                } else {
                    st.note = format!("{} bytes, {} records", good, recs.len());
                }
            }
        }
        out.push(st);
    }

    Ok(out)
}
