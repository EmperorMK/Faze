use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs;
use std::path::Path;

use crate::core::{FazeError, Result};
use crate::encrypt::EncryptionConfig;
use crate::manifest::{read_manifest, write_manifest, MANIFEST_NAME};
use crate::sst;
use crate::vlog;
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

    // Vlog files: walk frame extents and cross-check the manifest's live
    // counts against what the files actually hold.
    let mut vlog_ids: Vec<u32> = Vec::new();
    if let Ok(entries) = fs::read_dir(dir) {
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            if let Some(rest) = name.strip_prefix("vlog-").and_then(|r| r.strip_suffix(".log")) {
                if let Ok(id) = rest.parse::<u32>() {
                    vlog_ids.push(id);
                }
            }
        }
    }
    vlog_ids.sort_unstable();

    let mut live_unseen: HashMap<String, i64> = manifest_opt
        .as_ref()
        .map(|m| m.vlog_live.clone())
        .unwrap_or_default();

    for fid in vlog_ids {
        let mut st = FileStatus {
            name: vlog::file_name(fid),
            kind: "vlog".to_string(),
            ok: false,
            note: String::new(),
            err: None,
        };
        match vlog::probe_file(dir, fid, cfg) {
            Err(e) => st.err = Some(e),
            Ok(good) => {
                let size = fs::metadata(dir.join(vlog::file_name(fid)))
                    .map(|md| md.len() as i64)
                    .unwrap_or(0);
                st.ok = true;
                st.note = if good < size {
                    format!("{} of {} bytes in full frames (torn tail)", good, size)
                } else {
                    format!("{} bytes in full frames", good)
                };
                let key = fid.to_string();
                if let Some(live) = live_unseen.get(&key).copied() {
                    // Live counts are plaintext value bytes, so the
                    // honest ceiling is the plaintext capacity of
                    // the full frames, not their raw extent (which
                    // includes frame headers and seal overhead).
                    let capacity = vlog::probe_live_capacity(dir, fid, cfg).unwrap_or(good);
                    if live > capacity {
                        st.ok = false;
                        st.err = Some(FazeError::Other(format!(
                            "manifest claims {} live bytes but the file holds {} plaintext bytes in full frames",
                            live, capacity
                        )));
                    }
                    live_unseen.remove(&key);
                }
            }
        }
        out.push(st);
    }
    for (k, live) in live_unseen {
        let name = k
            .parse::<u32>()
            .map(vlog::file_name)
            .unwrap_or_else(|_| format!("vlog-{}.log", k));
        out.push(FileStatus {
            name,
            kind: "vlog".to_string(),
            ok: false,
            note: String::new(),
            err: Some(FazeError::Other(format!(
                "listed in the manifest ({} live bytes) but no such file on disk",
                live
            ))),
        });
    }

    Ok(out)
}

/// Repair mode: clamp the manifest's live vlog counts to what the files
/// actually hold, dropping entries whose files are definitively gone,
/// and rewrite the manifest when anything changed. Returns one line per
/// action taken (empty when the manifest is already consistent).
///
/// Any other probe failure (missing or wrong key, IO error, corrupt
/// header) aborts repair with that error and leaves the manifest
/// untouched: dropping the entry would mark live vlog bytes as dead
/// and invite garbage collection of data that is still referenced.
pub fn repair(dir: &Path, cfg: Option<&EncryptionConfig>) -> Result<Vec<String>> {
    let mut acts: Vec<String> = Vec::new();
    let mut m = read_manifest(dir, cfg)
        .map_err(|e| FazeError::Other(format!("cannot read the manifest: {}", e)))?;
    let mut changed = false;
    let keys: Vec<String> = m.vlog_live.keys().cloned().collect();
    for k in keys {
        let fid = match k.parse::<u32>() {
            Ok(v) => v,
            Err(_) => {
                acts.push(format!("vlog_live key {:?} is not a file id, dropped", k));
                m.vlog_live.remove(&k);
                changed = true;
                continue;
            }
        };
        match vlog::probe_live_capacity(dir, fid, cfg) {
            Ok(capacity) => {
                // Clamp in the unit live counts are kept in
                // (plaintext value bytes). Clamping to the raw
                // frame extent left header and seal overhead in
                // the count, a residue no later drop could subtract,
                // so the file could never be reclaimed.
                let live = m.vlog_live[&k];
                if live > capacity {
                    m.vlog_live.insert(k.clone(), capacity);
                    acts.push(format!(
                        "vlog-{}: clamped live bytes {} -> {} (plaintext bytes the file actually holds)",
                        k, live, capacity
                    ));
                    changed = true;
                }
            }
            Err(FazeError::Io(ref e)) if e.kind() == std::io::ErrorKind::NotFound => {
                m.vlog_live.remove(&k);
                acts.push(format!("vlog-{}: no such file on disk, entry dropped", k));
                changed = true;
            }
            Err(e) => {
                // Not proof of absence: keep the entry and fail without
                // rewriting the manifest, so no earlier clamp or drop
                // from this run is persisted either.
                return Err(match e {
                    FazeError::Corrupt(msg) => {
                        FazeError::Corrupt(format!("vlog-{}: {}", k, msg))
                    }
                    FazeError::Format(msg) => {
                        FazeError::Format(format!("vlog-{}: {}", k, msg))
                    }
                    FazeError::Encrypted(msg) => {
                        FazeError::Encrypted(format!("vlog-{}: {}", k, msg))
                    }
                    FazeError::WrongKey(msg) => {
                        FazeError::WrongKey(format!("vlog-{}: {}", k, msg))
                    }
                    FazeError::Other(msg) => {
                        FazeError::Other(format!("vlog-{}: {}", k, msg))
                    }
                    other => other,
                });
            }
        }
    }
    if changed {
        write_manifest(dir, &m, cfg)?;
        acts.push("manifest rewritten".to_string());
    }
    Ok(acts)
}
