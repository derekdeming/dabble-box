use crate::{Result, StorageError};
use aes_gcm_siv::{
    Aes256GcmSiv, Nonce,
    aead::{Aead, KeyInit, Payload},
};
use dabblebox_core::{ChunkId, TenantId};
use hkdf::Hkdf;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use std::io::Read;
use zeroize::{Zeroize, ZeroizeOnDrop};

const MAGIC: &[u8; 4] = b"DBX1";
pub const ENVELOPE_OVERHEAD: usize = 64 * 1024;

#[derive(Zeroize, ZeroizeOnDrop)]
pub struct RootKey([u8; 32]);
impl RootKey {
    pub fn new(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }
    pub fn from_hex(value: &str) -> Result<Self> {
        let mut key = [0; 32];
        hex::decode_to_slice(value.trim(), &mut key).map_err(|_| {
            StorageError::Configuration("root key must contain exactly 32 hexadecimal bytes".into())
        })?;
        Ok(Self(key))
    }
    pub fn tenant(&self, tenant: &TenantId) -> Result<TenantKey> {
        let mut bytes = [0; 32];
        Hkdf::<Sha256>::new(Some(b"dabblebox/tenant/v1"), &self.0)
            .expand(tenant.as_str().as_bytes(), &mut bytes)
            .map_err(|_| StorageError::Integrity("key derivation"))?;
        Ok(TenantKey {
            key: bytes,
            tenant: tenant.clone(),
        })
    }
}

#[derive(Zeroize, ZeroizeOnDrop)]
pub struct TenantKey {
    key: [u8; 32],
    #[zeroize(skip)]
    tenant: TenantId,
}

impl TenantKey {
    pub fn id(&self, kind: u8, plaintext: &[u8]) -> Result<ChunkId> {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&self.key)
            .map_err(|_| StorageError::Integrity("key length"))?;
        mac.update(b"dabblebox/content/v1");
        mac.update(&[kind]);
        mac.update(plaintext);
        Ok(ChunkId(mac.finalize().into_bytes().into()))
    }
    fn cipher(&self, kind: u8, id: ChunkId) -> Result<Aes256GcmSiv> {
        let mut key = [0; 32];
        let mut context = Vec::from(b"dabblebox/encryption/v1".as_slice());
        context.push(kind);
        context.extend_from_slice(&id.0);
        Hkdf::<Sha256>::new(None, &self.key)
            .expand(&context, &mut key)
            .map_err(|_| StorageError::Integrity("key derivation"))?;
        let cipher =
            Aes256GcmSiv::new_from_slice(&key).map_err(|_| StorageError::Integrity("cipher key"));
        key.zeroize();
        cipher
    }
    fn associated_data(&self, header: &[u8], id: ChunkId) -> Vec<u8> {
        let mut aad = Vec::with_capacity(header.len() + self.tenant.as_str().len() + 32);
        aad.extend_from_slice(header);
        aad.extend_from_slice(self.tenant.as_str().as_bytes());
        aad.extend_from_slice(&id.0);
        aad
    }
    pub fn seal(&self, kind: u8, plaintext: &[u8], limit: usize) -> Result<(ChunkId, Vec<u8>)> {
        if plaintext.is_empty() || plaintext.len() > limit || plaintext.len() > u32::MAX as usize {
            return Err(StorageError::Integrity("plaintext length"));
        }
        let id = self.id(kind, plaintext)?;
        Ok((id, self.seal_with_id(kind, id, plaintext, limit)?))
    }
    /// The caller has checked the length and computed the ID for this plaintext and kind.
    pub(crate) fn seal_with_id(
        &self,
        kind: u8,
        id: ChunkId,
        plaintext: &[u8],
        limit: usize,
    ) -> Result<Vec<u8>> {
        let compressed = zstd::stream::encode_all(plaintext, 3)?;
        let mut envelope = Vec::from(MAGIC.as_slice());
        envelope.push(kind);
        envelope.extend_from_slice(&(plaintext.len() as u32).to_le_bytes());
        let aad = self.associated_data(&envelope, id);
        // A distinct key per content ID; GCM-SIV also tolerates nonce misuse.
        let ciphertext = self
            .cipher(kind, id)?
            .encrypt(
                Nonce::from_slice(&id.0[..12]),
                Payload {
                    msg: &compressed,
                    aad: &aad,
                },
            )
            .map_err(|_| StorageError::Integrity("encryption"))?;
        envelope.extend_from_slice(&ciphertext);
        if envelope.len() > limit + ENVELOPE_OVERHEAD {
            return Err(StorageError::Integrity("encoded length"));
        }
        Ok(envelope)
    }
    pub fn open(&self, kind: u8, id: ChunkId, envelope: &[u8], limit: usize) -> Result<Vec<u8>> {
        if envelope.len() < 25
            || envelope.len() > limit + ENVELOPE_OVERHEAD
            || &envelope[..4] != MAGIC
            || envelope[4] != kind
        {
            return Err(StorageError::Integrity("envelope header"));
        }
        let mut length = [0; 4];
        length.copy_from_slice(&envelope[5..9]);
        let expected = u32::from_le_bytes(length) as usize;
        if expected == 0 || expected > limit {
            return Err(StorageError::Integrity("declared length"));
        }
        let aad = self.associated_data(&envelope[..9], id);
        let compressed = self
            .cipher(kind, id)?
            .decrypt(
                Nonce::from_slice(&id.0[..12]),
                Payload {
                    msg: &envelope[9..],
                    aad: &aad,
                },
            )
            .map_err(|_| StorageError::Integrity("authentication"))?;
        let mut decoder =
            zstd::stream::read::Decoder::new(compressed.as_slice())?.take(expected as u64 + 1);
        let mut plaintext = Vec::with_capacity(expected);
        decoder.read_to_end(&mut plaintext)?;
        if plaintext.len() != expected || self.id(kind, &plaintext)? != id {
            return Err(StorageError::Integrity("content identity"));
        }
        Ok(plaintext)
    }
    pub fn sign(&self, value: &[u8]) -> Result<Vec<u8>> {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&self.key)
            .map_err(|_| StorageError::Integrity("key length"))?;
        mac.update(b"dabblebox/ready/v1");
        mac.update(value);
        Ok(mac.finalize().into_bytes().to_vec())
    }
    pub fn verify(&self, value: &[u8], tag: &[u8]) -> Result<()> {
        let mut mac = <Hmac<Sha256> as Mac>::new_from_slice(&self.key)
            .map_err(|_| StorageError::Integrity("key length"))?;
        mac.update(b"dabblebox/ready/v1");
        mac.update(value);
        mac.verify_slice(tag)
            .map_err(|_| StorageError::Integrity("READY authentication"))
    }
}
