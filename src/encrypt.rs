use aes_gcm::aead::{AeadInPlace, KeyInit};
use aes_gcm::{Aes256Gcm, Nonce};
use rand::rngs::OsRng;
use rand::RngCore;
use sha2::{Digest, Sha256};

use crate::core::{FazeError, Result};

pub const MAGIC: &[u8; 8] = b"FZENCRT\x01";
pub const KEY_LEN: usize = 32;
pub const NONCE_LEN: usize = 12;
pub const TAG_LEN: usize = 16;
pub const WRAPPED_DEK_LEN: usize = NONCE_LEN + KEY_LEN + TAG_LEN; // 60 bytes
pub const FILE_HEADER_LEN: usize = 8 + 8 + WRAPPED_DEK_LEN; // 76 bytes
pub const MIN_MATERIAL_LEN: usize = 8;

pub const SCOPE_VLOG: &[u8] = b"faze/vlog/v1";
pub const SCOPE_WAL: &[u8] = b"faze/wal/v1";
pub const SCOPE_SST: &[u8] = b"faze/sst/v1";
pub const SCOPE_MANIFEST: &[u8] = b"faze/manifest/v1";

pub const BLOCK_DATA: u8 = 1;
pub const BLOCK_INDEX: u8 = 2;
pub const BLOCK_BLOOM: u8 = 3;

#[derive(Clone)]
pub struct EncryptionConfig {
    key: [u8; KEY_LEN],
    id: u32,
    cipher: Aes256Gcm,
}

impl Drop for EncryptionConfig {
    fn drop(&mut self) {
        for b in &mut self.key {
            unsafe { std::ptr::write_volatile(b, 0) };
        }
    }
}

impl std::fmt::Debug for EncryptionConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EncryptionConfig")
            .field("id", &format_args!("{:08x}", self.id))
            .finish()
    }
}

impl EncryptionConfig {
    pub fn new(material: &[u8]) -> Result<Self> {
        if material.len() < MIN_MATERIAL_LEN {
            return Err(FazeError::Other(format!(
                "encrypt: key material too short ({} bytes, need >= {})",
                material.len(),
                MIN_MATERIAL_LEN
            )));
        }
        let sum: [u8; 32] = Sha256::digest(material).into();
        let mut id_hasher = Sha256::new();
        id_hasher.update(b"faze/keyid\x00");
        id_hasher.update(sum);
        let id_sum = id_hasher.finalize();
        let id = u32::from_be_bytes(id_sum[0..4].try_into().unwrap());
        let cipher = Aes256Gcm::new_from_slice(&sum)
            .map_err(|e| FazeError::Other(format!("encrypt: cipher init: {}", e)))?;
        Ok(Self {
            key: sum,
            id,
            cipher,
        })
    }

    pub fn key_id(&self) -> u32 {
        self.id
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
        self.cipher
            .encrypt_in_place(nonce, scope, &mut sealed)
            .map_err(|_| FazeError::Other("encrypt: wrap DEK failed".into()))?;

        let wrapped_len = (NONCE_LEN + sealed.len()) as u32;
        let mut hdr = Vec::with_capacity(8 + 8 + wrapped_len as usize);
        hdr.extend_from_slice(MAGIC);
        hdr.extend_from_slice(&self.id.to_be_bytes());
        hdr.extend_from_slice(&wrapped_len.to_be_bytes());
        hdr.extend_from_slice(&nonce_bytes);
        hdr.extend_from_slice(&sealed);
        Ok((fc, hdr))
    }

    pub fn open_file(&self, header: &[u8], scope: &[u8]) -> Result<FileCipher> {
        if header.len() < MAGIC.len() + 8 + WRAPPED_DEK_LEN {
            return Err(FazeError::Encrypted("short header".into()));
        }
        if &header[..MAGIC.len()] != MAGIC {
            return Err(FazeError::Other(
                "encrypt: not an encrypted-file header".into(),
            ));
        }
        let id = u32::from_be_bytes(header[8..12].try_into().unwrap());
        if id != self.id {
            return Err(FazeError::WrongKey(format!(
                "file sealed under key {:08x}, this key is {:08x}",
                id, self.id
            )));
        }
        let wlen = u32::from_be_bytes(header[12..16].try_into().unwrap()) as usize;
        if wlen != WRAPPED_DEK_LEN {
            return Err(FazeError::Encrypted(format!(
                "bad wrapped-key length {}",
                wlen
            )));
        }
        let wrapped = &header[16..];
        if wrapped.len() < WRAPPED_DEK_LEN {
            return Err(FazeError::Encrypted("truncated wrapped key".into()));
        }
        let nonce = Nonce::from_slice(&wrapped[..NONCE_LEN]);
        let mut buf = wrapped[NONCE_LEN..].to_vec();
        self.cipher
            .decrypt_in_place(nonce, scope, &mut buf)
            .map_err(|_| FazeError::WrongKey("unwrapping file key failed".into()))?;
        if buf.len() != KEY_LEN {
            return Err(FazeError::WrongKey("bad unwrapped DEK length".into()));
        }
        let mut dek = [0u8; KEY_LEN];
        dek.copy_from_slice(&buf);
        FileCipher::from_dek(dek)
    }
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
    b.len() >= MAGIC.len() && &b[..MAGIC.len()] == MAGIC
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
    if &prefix[..MAGIC.len()] != MAGIC {
        return Err(FazeError::Other(
            "encrypt: not an encrypted-file header".into(),
        ));
    }
    let wlen = u32::from_be_bytes(prefix[12..16].try_into().unwrap()) as usize;
    if wlen == 0 || wlen > 4096 {
        return Err(FazeError::Other(
            "encrypt: implausible wrapped-key length".into(),
        ));
    }
    Ok(MAGIC.len() + 8 + wlen)
}
