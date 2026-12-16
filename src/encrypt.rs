use std::collections::HashMap;
use std::sync::Arc;

use parking_lot::Mutex;

use aes_gcm::aead::{AeadInPlace, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use rand::rngs::OsRng;
use rand::RngCore;
use sha2::{Digest, Sha256};

use crate::core::{FazeError, Result};

/// Legacy header magic (v1): key material hashed once with SHA-256,
/// deterministic key_id in the header. Read-only support: existing
/// encrypted stores keep opening, new files are never written this way.
pub const MAGIC: &[u8; 8] = b"FZENCRT\x01";
/// Current header magic (v2): PBKDF2-HMAC-SHA256 with a random salt
/// stored in the header, no deterministic key identifier.
pub const MAGIC_V2: &[u8; 8] = b"FZENCRT\x02";
pub const KEY_LEN: usize = 32;
pub const NONCE_LEN: usize = 12;
pub const TAG_LEN: usize = 16;
pub const SALT_LEN: usize = 16;
pub const WRAPPED_DEK_LEN: usize = NONCE_LEN + KEY_LEN + TAG_LEN; // 60 bytes
/// v2 header: magic(8) + iterations(4) + wrapped_len(4) + salt(16) +
/// wrapped DEK(60).
pub const FILE_HEADER_LEN: usize = 8 + 4 + 4 + SALT_LEN + WRAPPED_DEK_LEN; // 92 bytes
/// v1 header: magic(8) + key_id(4) + wrapped_len(4) + wrapped DEK(60).
pub const LEGACY_FILE_HEADER_LEN: usize = 8 + 4 + 4 + WRAPPED_DEK_LEN; // 76 bytes
pub const MIN_MATERIAL_LEN: usize = 8;
/// OWASP-recommended iteration count for PBKDF2-HMAC-SHA256. Paid
/// once per EncryptionConfig and once per distinct salt opened, then
/// cached: per-file operations never re-derive.
pub const PBKDF2_ITERATIONS: u32 = 600_000;
/// Upper bound accepted from a header, so a crafted file cannot make
/// open burn unbounded CPU in the KDF.
const MAX_PBKDF2_ITERATIONS: u32 = 5_000_000;

pub const SCOPE_VLOG: &[u8] = b"faze/vlog/v1";
pub const SCOPE_WAL: &[u8] = b"faze/wal/v1";
pub const SCOPE_SST: &[u8] = b"faze/sst/v1";
pub const SCOPE_MANIFEST: &[u8] = b"faze/manifest/v1";

pub const BLOCK_DATA: u8 = 1;
pub const BLOCK_INDEX: u8 = 2;
pub const BLOCK_BLOOM: u8 = 3;

/// PBKDF2-HMAC-SHA256 deriving a 32-byte key (one block). The HMAC
/// pad states are precomputed once; each iteration is two hash
/// finalizations over cloned states, no allocation.
pub(crate) fn pbkdf2_hmac_sha256(material: &[u8], salt: &[u8], iterations: u32) -> [u8; 32] {
    let mut key_block = [0u8; 64];
    if material.len() > 64 {
        let hashed: [u8; 32] = Sha256::digest(material).into();
        key_block[..32].copy_from_slice(&hashed);
    } else {
        key_block[..material.len()].copy_from_slice(material);
    }
    let mut inner0 = Sha256::new();
    inner0.update(key_block.map(|b| b ^ 0x36));
    let mut outer0 = Sha256::new();
    outer0.update(key_block.map(|b| b ^ 0x5c));
    let hmac = |msg: &[u8]| -> [u8; 32] {
        let mut inner = inner0.clone();
        inner.update(msg);
        let inner_hash = inner.finalize();
        let mut outer = outer0.clone();
        outer.update(inner_hash);
        outer.finalize().into()
    };

    let mut msg = Vec::with_capacity(salt.len() + 4);
    msg.extend_from_slice(salt);
    msg.extend_from_slice(&1u32.to_be_bytes());
    let mut u = hmac(&msg);
    let mut out = u;
    for _ in 1..iterations {
        u = hmac(&u);
        for i in 0..32 {
            out[i] ^= u[i];
        }
    }
    out
}

fn legacy_master_key(material: &[u8]) -> [u8; KEY_LEN] {
    Sha256::digest(material).into()
}

fn legacy_key_id(material: &[u8]) -> u32 {
    let sum = legacy_master_key(material);
    let mut id_hasher = Sha256::new();
    id_hasher.update(b"faze/keyid\x00");
    id_hasher.update(sum);
    let id_sum = id_hasher.finalize();
    u32::from_be_bytes(id_sum[0..4].try_into().unwrap())
}

pub struct EncryptionConfig {
    material: Vec<u8>,
    salt: [u8; SALT_LEN],
    iterations: u32,
    key: [u8; KEY_LEN],
    cipher: Aes256Gcm,
    legacy_id: u32,
    /// Derived keys for foreign salts (opening a store written by a
    /// different config instance), keyed by (salt, iterations).
    cache: Arc<Mutex<HashMap<([u8; SALT_LEN], u32), [u8; KEY_LEN]>>>,
    /// Test-only: write v1 headers, to prove existing encrypted
    /// stores still open. Never set outside tests.
    #[cfg(test)]
    write_legacy: bool,
}

impl Clone for EncryptionConfig {
    fn clone(&self) -> Self {
        Self {
            material: self.material.clone(),
            salt: self.salt,
            iterations: self.iterations,
            key: self.key,
            cipher: Aes256Gcm::new_from_slice(&self.key).expect("32-byte key"),
            legacy_id: self.legacy_id,
            cache: Arc::clone(&self.cache),
            #[cfg(test)]
            write_legacy: self.write_legacy,
        }
    }
}

impl Drop for EncryptionConfig {
    fn drop(&mut self) {
        for b in &mut self.material {
            unsafe { std::ptr::write_volatile(b, 0) };
        }
        for b in &mut self.key {
            unsafe { std::ptr::write_volatile(b, 0) };
        }
    }
}

impl std::fmt::Debug for EncryptionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptionConfig")
            .field("iterations", &self.iterations)
            .finish()
    }
}

impl EncryptionConfig {
    /// Derive the master key with PBKDF2-HMAC-SHA256 under a fresh
    /// random salt. The salt and iteration count travel in every v2
    /// file header this config writes, so the same material opens
    /// the store later; two configs (two databases) with the same
    /// material get different salts and therefore different keys.
    /// Material is retained so legacy v1 headers and foreign v2
    /// salts can be derived on open.
    pub fn new(material: &[u8]) -> Result<Self> {
        if material.len() < MIN_MATERIAL_LEN {
            return Err(FazeError::Other(format!(
                "encrypt: key material too short ({} bytes, need >= {})",
                material.len(),
                MIN_MATERIAL_LEN
            )));
        }
        let mut salt = [0u8; SALT_LEN];
        OsRng.fill_bytes(&mut salt);
        let iterations = PBKDF2_ITERATIONS;
        let key = pbkdf2_hmac_sha256(material, &salt, iterations);
        let cipher = Aes256Gcm::new_from_slice(&key)
            .map_err(|e| FazeError::Other(format!("encrypt: cipher init: {}", e)))?;
        Ok(Self {
            material: material.to_vec(),
            salt,
            iterations,
            key,
            cipher,
            legacy_id: legacy_key_id(material),
            cache: Arc::new(Mutex::new(HashMap::new())),
            #[cfg(test)]
            write_legacy: false,
        })
    }

    #[cfg(test)]
    pub(crate) fn legacy_for_test(material: &[u8]) -> Result<Self> {
        let mut cfg = Self::new(material)?;
        cfg.write_legacy = true;
        Ok(cfg)
    }

    /// Legacy v1 key identifier. Retained for API compatibility;
    /// v2 headers do not carry it.
    pub fn key_id(&self) -> u32 {
        self.legacy_id
    }

    fn derive(&self, salt: &[u8; SALT_LEN], iterations: u32) -> [u8; KEY_LEN] {
        if *salt == self.salt && iterations == self.iterations {
            return self.key;
        }
        if let Some(k) = self.cache.lock().get(&(*salt, iterations)) {
            return *k;
        }
        let key = pbkdf2_hmac_sha256(&self.material, salt, iterations);
        let mut cache = self.cache.lock();
        if cache.len() < 16 {
            cache.insert((*salt, iterations), key);
        }
        key
    }

    pub fn new_file(&self, scope: &[u8]) -> Result<(FileCipher, Vec<u8>)> {
        let mut dek = [0u8; KEY_LEN];
        OsRng.fill_bytes(&mut dek);
        let fc = FileCipher::from_dek(dek)?;
        let mut nonce_bytes = [0u8; NONCE_LEN];
        OsRng.fill_bytes(&mut nonce_bytes);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let mut sealed = Vec::with_capacity(KEY_LEN + TAG_LEN);
        sealed.extend_from_slice(&dek);

        #[cfg(test)]
        if self.write_legacy {
            let legacy_key = legacy_master_key(&self.material);
            let legacy_cipher = Aes256Gcm::new_from_slice(&legacy_key)
                .map_err(|e| FazeError::Other(format!("encrypt: cipher init: {}", e)))?;
            legacy_cipher
                .encrypt_in_place(nonce, scope, &mut sealed)
                .map_err(|_| FazeError::Other("encrypt: wrap DEK failed".into()))?;
            let wrapped_len = (NONCE_LEN + sealed.len()) as u32;
            let mut hdr = Vec::with_capacity(LEGACY_FILE_HEADER_LEN);
            hdr.extend_from_slice(MAGIC);
            hdr.extend_from_slice(&self.legacy_id.to_be_bytes());
            hdr.extend_from_slice(&wrapped_len.to_be_bytes());
            hdr.extend_from_slice(&nonce_bytes);
            hdr.extend_from_slice(&sealed);
            return Ok((fc, hdr));
        }

        self.cipher
            .encrypt_in_place(nonce, scope, &mut sealed)
            .map_err(|_| FazeError::Other("encrypt: wrap DEK failed".into()))?;

        let wrapped_len = (SALT_LEN + NONCE_LEN + sealed.len()) as u32;
        let mut hdr = Vec::with_capacity(FILE_HEADER_LEN);
        hdr.extend_from_slice(MAGIC_V2);
        hdr.extend_from_slice(&self.iterations.to_be_bytes());
        hdr.extend_from_slice(&wrapped_len.to_be_bytes());
        hdr.extend_from_slice(&self.salt);
        hdr.extend_from_slice(&nonce_bytes);
        hdr.extend_from_slice(&sealed);
        Ok((fc, hdr))
    }

    pub fn open_file(&self, header: &[u8], scope: &[u8]) -> Result<FileCipher> {
        if header.len() < 16 {
            return Err(FazeError::Encrypted("short header".into()));
        }
        let magic = &header[..8];
        if magic == MAGIC {
            return self.open_file_legacy(header, scope);
        }
        if magic != MAGIC_V2 {
            return Err(FazeError::Other(
                "encrypt: not an encrypted-file header".into(),
            ));
        }
        let iterations = u32::from_be_bytes(header[8..12].try_into().unwrap());
        if iterations == 0 || iterations > MAX_PBKDF2_ITERATIONS {
            return Err(FazeError::Encrypted(format!(
                "implausible KDF iteration count {}",
                iterations
            )));
        }
        let wlen = u32::from_be_bytes(header[12..16].try_into().unwrap()) as usize;
        if wlen != SALT_LEN + WRAPPED_DEK_LEN {
            return Err(FazeError::Encrypted(format!(
                "bad wrapped-key length {}",
                wlen
            )));
        }
        if header.len() < FILE_HEADER_LEN {
            return Err(FazeError::Encrypted("truncated header".into()));
        }
        let mut salt = [0u8; SALT_LEN];
        salt.copy_from_slice(&header[16..16 + SALT_LEN]);
        let wrapped = &header[16 + SALT_LEN..FILE_HEADER_LEN];
        let key = self.derive(&salt, iterations);
        let cipher = Aes256Gcm::new_from_slice(&key)
            .map_err(|e| FazeError::Other(format!("encrypt: cipher init: {}", e)))?;
        unwrap_dek(&cipher, wrapped, scope)
    }

    fn open_file_legacy(&self, header: &[u8], scope: &[u8]) -> Result<FileCipher> {
        if header.len() < LEGACY_FILE_HEADER_LEN {
            return Err(FazeError::Encrypted("short header".into()));
        }
        let id = u32::from_be_bytes(header[8..12].try_into().unwrap());
        if id != self.legacy_id {
            return Err(FazeError::WrongKey(format!(
                "file sealed under key {:08x}, this key is {:08x}",
                id, self.legacy_id
            )));
        }
        let wlen = u32::from_be_bytes(header[12..16].try_into().unwrap()) as usize;
        if wlen != WRAPPED_DEK_LEN {
            return Err(FazeError::Encrypted(format!(
                "bad wrapped-key length {}",
                wlen
            )));
        }
        let wrapped = &header[16..LEGACY_FILE_HEADER_LEN];
        let key = legacy_master_key(&self.material);
        let cipher = Aes256Gcm::new_from_slice(&key)
            .map_err(|e| FazeError::Other(format!("encrypt: cipher init: {}", e)))?;
        unwrap_dek(&cipher, wrapped, scope)
    }
}

fn unwrap_dek(cipher: &Aes256Gcm, wrapped: &[u8], scope: &[u8]) -> Result<FileCipher> {
    if wrapped.len() < WRAPPED_DEK_LEN {
        return Err(FazeError::Encrypted("truncated wrapped key".into()));
    }
    let nonce = Nonce::from_slice(&wrapped[..NONCE_LEN]);
    let mut buf = wrapped[NONCE_LEN..NONCE_LEN + KEY_LEN + TAG_LEN].to_vec();
    cipher
        .decrypt_in_place(nonce, scope, &mut buf)
        .map_err(|_| FazeError::WrongKey("unwrapping file key failed".into()))?;
    if buf.len() != KEY_LEN {
        return Err(FazeError::WrongKey("bad unwrapped DEK length".into()));
    }
    let mut dek = [0u8; KEY_LEN];
    dek.copy_from_slice(&buf);
    FileCipher::from_dek(dek)
}

pub struct FileCipher {
    dek: [u8; KEY_LEN],
    aead: Aes256Gcm,
}

impl Drop for FileCipher {
    fn drop(&mut self) {
        for b in &mut self.dek {
            unsafe { std::ptr::write_volatile(b, 0) };
        }
    }
}

impl FileCipher {
    fn from_dek(dek: [u8; KEY_LEN]) -> Result<Self> {
        let aead = Aes256Gcm::new_from_slice(&dek)
            .map_err(|e| FazeError::Other(format!("encrypt: dek init: {}", e)))?;
        Ok(Self { dek, aead })
    }

    #[inline]
    pub fn seal(&self, plain: &[u8], aad: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(NONCE_LEN + plain.len() + TAG_LEN);
        self.seal_into(plain, aad, &mut out);
        out
    }

    #[inline]
    pub fn seal_append(&self, plain: &[u8], aad: &[u8], out: &mut Vec<u8>) -> usize {
        let start = out.len();
        out.reserve(NONCE_LEN + plain.len() + TAG_LEN);
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rand::thread_rng().fill_bytes(&mut nonce_bytes);
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(plain);
        let nonce = Nonce::from_slice(&nonce_bytes);
        let tag = self
            .aead
            .encrypt_in_place_detached(nonce, aad, &mut out[start + NONCE_LEN..])
            .expect("aes-gcm encrypt_in_place_detached");
        out.extend_from_slice(tag.as_slice());
        out.len() - start
    }

    #[inline]
    pub fn seal_into(&self, plain: &[u8], aad: &[u8], out: &mut Vec<u8>) {
        out.clear();
        self.seal_append(plain, aad, out);
    }

    #[inline]
    pub fn open(&self, blob: &[u8], aad: &[u8]) -> Result<Vec<u8>> {
        let mut out = Vec::new();
        self.open_into(blob, aad, &mut out)?;
        Ok(out)
    }

    #[inline]
    pub fn open_into(&self, blob: &[u8], aad: &[u8], out: &mut Vec<u8>) -> Result<()> {
        if blob.len() < NONCE_LEN + TAG_LEN {
            return Err(FazeError::Corrupt("ciphertext too short".into()));
        }
        let nonce = Nonce::from_slice(&blob[..NONCE_LEN]);
        let ct_len = blob.len() - NONCE_LEN - TAG_LEN;
        let ct_start = NONCE_LEN;
        let tag_start = NONCE_LEN + ct_len;
        out.clear();
        out.extend_from_slice(&blob[ct_start..tag_start]);
        let tag = aes_gcm::Tag::from_slice(&blob[tag_start..]);
        self.aead
            .decrypt_in_place_detached(nonce, aad, out.as_mut_slice(), tag)
            .map_err(|_| FazeError::Encrypted("authentication failed".into()))
    }
}

#[inline]
pub fn is_encrypted(b: &[u8]) -> bool {
    b.len() >= 8 && (&b[..8] == MAGIC || &b[..8] == MAGIC_V2)
}

#[inline]
pub fn record_aad(off: u64) -> [u8; 8] {
    off.to_be_bytes()
}

#[inline]
pub fn block_aad(kind: u8, off: u64) -> [u8; 9] {
    let mut out = [0u8; 9];
    out[0] = kind;
    out[1..9].copy_from_slice(&off.to_be_bytes());
    out
}

pub fn header_len(prefix: &[u8]) -> Result<usize> {
    if prefix.len() < 16 {
        return Err(FazeError::Other("encrypt: short header prefix".into()));
    }
    let expected = if &prefix[..8] == MAGIC {
        WRAPPED_DEK_LEN
    } else if &prefix[..8] == MAGIC_V2 {
        SALT_LEN + WRAPPED_DEK_LEN
    } else {
        return Err(FazeError::Other(
            "encrypt: not an encrypted-file header".into(),
        ));
    };
    let wlen = u32::from_be_bytes(prefix[12..16].try_into().unwrap()) as usize;
    if wlen != expected {
        return Err(FazeError::Other(format!(
            "encrypt: implausible wrapped-key length {}",
            wlen
        )));
    }
    Ok(16 + wlen)
}
