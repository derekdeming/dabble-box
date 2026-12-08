use super::{CHUNK_KIND, ChunkResolver};
use crate::{Result, StorageError, cache::ChunkKey, crypto::TenantKey};
use bytes::Bytes;
use dabblebox_core::{
    CHUNK_BYTES, ChunkId, MAX_MANIFEST_BYTES, TenantId,
    manifest::{Artifact, Chunk},
};
use std::{
    collections::HashSet,
    fs::File,
    io::{Read, Seek, SeekFrom},
    path::Path,
    sync::{Arc, atomic::Ordering},
};

/// Records chunks that this capture has written and read back from durable storage.
pub struct ChunkWriter<'a> {
    resolver: &'a ChunkResolver,
    tenant: &'a TenantId,
    key: Arc<TenantKey>,
    written: HashSet<ChunkId>,
    full_zero: Option<ChunkId>,
}

impl ChunkResolver {
    pub fn writer<'a>(&'a self, tenant: &'a TenantId) -> Result<ChunkWriter<'a>> {
        Ok(ChunkWriter {
            resolver: self,
            tenant,
            key: Arc::new(self.keys.tenant(tenant)?),
            written: HashSet::new(),
            full_zero: None,
        })
    }
}

impl ChunkWriter<'_> {
    pub fn tenant(&self) -> &TenantId {
        self.tenant
    }

    pub async fn put_chunk(&mut self, plaintext: Bytes) -> Result<Chunk> {
        let resolver = self.resolver;
        if resolver.closed.load(Ordering::Acquire) {
            return Err(StorageError::Worker);
        }
        let count = plaintext.len();
        if count == 0 || count > CHUNK_BYTES {
            return Err(StorageError::Integrity("plaintext length"));
        }
        tokio::time::timeout(resolver.deadline, async {
            let _permit = resolver
                .requests
                .acquire()
                .await
                .map_err(|_| StorageError::Worker)?;
            let key = self.key.clone();
            let data = plaintext.clone();
            let full_zero = self.full_zero;
            let (id, zero) = resolver
                .blocking(move || {
                    let zero = count == CHUNK_BYTES && data.iter().all(|&byte| byte == 0);
                    let id = match full_zero {
                        Some(id) if zero => id,
                        _ => key.id(CHUNK_KIND, &data)?,
                    };
                    Ok((id, zero))
                })
                .await?;
            let chunk = Chunk {
                id,
                bytes: count as u32,
            };
            if self.written.contains(&id) {
                return Ok(chunk);
            }
            let key = self.key.clone();
            let encoded = resolver
                .blocking(move || key.seal_with_id(CHUNK_KIND, id, &plaintext, CHUNK_BYTES))
                .await?;
            let encoded = Bytes::from(encoded);
            resolver
                .durable
                .put_immutable(&ChunkResolver::chunk_path(self.tenant, id), encoded.clone())
                .await?;
            resolver
                .verify_durable(self.tenant, id, chunk.bytes)
                .await?;
            resolver
                .disk
                .insert(
                    ChunkKey {
                        tenant: self.tenant.clone(),
                        id,
                    },
                    encoded,
                )
                .await?;
            self.written.insert(id);
            if zero {
                self.full_zero = Some(id);
            }
            Ok(chunk)
        })
        .await
        .map_err(|_| StorageError::Deadline)?
    }

    pub async fn ingest_file(&mut self, path: &Path) -> Result<Artifact> {
        let file = tokio::fs::File::open(path).await?;
        let bytes = file.metadata().await?.len();
        if bytes == 0 {
            return Err(StorageError::Integrity("empty artifact"));
        }
        let positions = bytes.div_ceil(CHUNK_BYTES as u64);
        // Even the hexadecimal IDs alone must fit in the manifest.
        if positions > (MAX_MANIFEST_BYTES / 64) as u64 {
            return Err(StorageError::Integrity(
                "artifact exceeds manifest size limit",
            ));
        }
        let mut file = file.into_std().await;
        let mut chunks = Vec::with_capacity(positions as usize);
        let mut offset = 0;
        while offset < bytes {
            let (next_file, data, copies) = self
                .resolver
                .blocking(move || {
                    let (data, copies) = read_chunk_run(&mut file, offset, bytes)?;
                    Ok((file, data, copies))
                })
                .await?;
            file = next_file;
            let chunk = self.put_chunk(data).await?;
            offset += u64::from(chunk.bytes) * copies;
            chunks.extend((0..copies).map(|_| chunk.clone()));
        }
        if tokio::fs::File::from_std(file).metadata().await?.len() != bytes {
            return Err(StorageError::Integrity("artifact changed during capture"));
        }
        Ok(Artifact { bytes, chunks })
    }
}

fn read_chunk_run(file: &mut File, offset: u64, length: u64) -> Result<(Bytes, u64)> {
    let count = (length - offset).min(CHUNK_BYTES as u64) as usize;
    #[cfg(any(target_os = "linux", target_os = "macos"))]
    if count == CHUNK_BYTES {
        use nix::{
            errno::Errno,
            unistd::{Whence, lseek},
        };
        // Only complete chunks before the next data byte can share this zero block.
        let next_data = match lseek(&*file, offset as i64, Whence::SeekData) {
            Ok(next) if (offset..=length).contains(&(next as u64)) => next as u64,
            Ok(_) => return Err(StorageError::Integrity("artifact changed during capture")),
            Err(Errno::ENXIO) => length,
            // Filesystems without extent information still support ordinary reads.
            Err(error)
                if [
                    Errno::EINVAL,
                    Errno::ENOTSUP,
                    Errno::EOPNOTSUPP,
                    Errno::ENOSYS,
                ]
                .contains(&error) =>
            {
                offset
            }
            Err(error) => return Err(std::io::Error::from(error).into()),
        };
        let copies = (next_data - offset) / CHUNK_BYTES as u64;
        if copies > 0 {
            return Ok((Bytes::from(vec![0; CHUNK_BYTES]), copies));
        }
    }
    file.seek(SeekFrom::Start(offset))?;
    let mut data = vec![0; count];
    file.read_exact(&mut data)?;
    Ok((Bytes::from(data), 1))
}
