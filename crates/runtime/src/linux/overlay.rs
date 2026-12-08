use crate::{Result, RuntimeError, linux::filesystem::reflink};
use bytes::Bytes;
use dabblebox_core::{CHUNK_BYTES, manifest::Artifact};
use dabblebox_storage::resolver::{ArtifactReader, ChunkWriter};
use std::{
    fs::{File, OpenOptions},
    os::unix::fs::FileExt,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

const BLOCK: usize = 4096;
struct Writes {
    file: File,
    dirty: Vec<u8>,
}

/// One private overlay per VM. Only bytes marked dirty are read from its sparse file.
pub struct OverlayDisk {
    base: ArtifactReader,
    path: PathBuf,
    writes: Mutex<Writes>,
}
pub struct FrozenDisk {
    base: ArtifactReader,
    file: Arc<File>,
    dirty: Vec<u8>,
}

impl OverlayDisk {
    pub fn create(base: ArtifactReader, path: PathBuf) -> Result<Self> {
        if !base.artifact.bytes.is_multiple_of(BLOCK as u64) {
            return Err(RuntimeError::Configuration(
                "disk length must be 4 KiB aligned".into(),
            ));
        }
        let blocks = base.artifact.bytes / BLOCK as u64;
        if blocks > 256 * 1024 * 1024 {
            return Err(RuntimeError::Configuration(
                "disk exceeds the 1 TiB overlay limit".into(),
            ));
        }
        let file = OpenOptions::new()
            .create_new(true)
            .read(true)
            .write(true)
            .open(&path)?;
        file.set_len(base.artifact.bytes)?;
        Ok(Self {
            base,
            path,
            writes: Mutex::new(Writes {
                file,
                dirty: vec![0; blocks.div_ceil(8) as usize],
            }),
        })
    }
    pub fn bytes(&self) -> u64 {
        self.base.artifact.bytes
    }
    pub async fn read(&self, offset: u64, count: usize) -> Result<Vec<u8>> {
        if offset
            .checked_add(count as u64)
            .is_none_or(|end| end > self.bytes())
            || count > CHUNK_BYTES
        {
            return Err(RuntimeError::Protocol("disk read outside bounds".into()));
        }
        let mut output = Vec::with_capacity(count);
        let end = offset + count as u64;
        let mut cursor = offset;
        while cursor < end {
            let block = (cursor / BLOCK as u64) as usize;
            let within = (cursor % BLOCK as u64) as usize;
            let length = ((end - cursor) as usize).min(BLOCK - within);
            let local = {
                let writes = self.writes.lock().map_err(|_| RuntimeError::Worker)?;
                if is_dirty(&writes.dirty, block) {
                    let mut data = vec![0; length];
                    writes.file.read_exact_at(&mut data, cursor)?;
                    Some(data)
                } else {
                    None
                }
            };
            let data = match local {
                Some(data) => data,
                None => self.base.read(cursor, length).await?,
            };
            output.extend_from_slice(&data);
            cursor += length as u64;
        }
        Ok(output)
    }
    pub async fn write(&self, offset: u64, data: &[u8]) -> Result<()> {
        let end = offset
            .checked_add(data.len() as u64)
            .ok_or_else(|| RuntimeError::Protocol("disk offset overflow".into()))?;
        if end > self.bytes() || data.len() > CHUNK_BYTES {
            return Err(RuntimeError::Protocol("disk write outside bounds".into()));
        }
        let mut cursor = offset;
        while cursor < end {
            let index = (cursor / BLOCK as u64) as usize;
            let block_start = (index * BLOCK) as u64;
            let within = (cursor - block_start) as usize;
            let count = ((end - cursor) as usize).min(BLOCK - within);
            // No shared-state guard is held while an absent base block is fetched.
            let mut block = if within == 0 && count == BLOCK {
                vec![0; BLOCK]
            } else {
                self.read(block_start, BLOCK).await?
            };
            {
                let mut writes = self.writes.lock().map_err(|_| RuntimeError::Worker)?;
                if count != BLOCK && is_dirty(&writes.dirty, index) {
                    writes.file.read_exact_at(&mut block, block_start)?;
                }
                block[within..within + count].copy_from_slice(
                    &data[(cursor - offset) as usize..(cursor - offset) as usize + count],
                );
                writes.file.write_all_at(&block, block_start)?;
                writes.dirty[index / 8] |= 1 << (index % 8);
            }
            cursor += count as u64;
        }
        Ok(())
    }
    pub fn flush(&self) -> Result<()> {
        self.writes
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .file
            .sync_all()?;
        Ok(())
    }
    /// Called only after guest quiescence and VMM pause; the mutex excludes the final write completion.
    pub fn freeze(&self, path: &Path) -> Result<FrozenDisk> {
        let writes = self.writes.lock().map_err(|_| RuntimeError::Worker)?;
        writes.file.sync_all()?;
        reflink(&self.path, path)?;
        Ok(FrozenDisk {
            base: self.base.clone(),
            file: Arc::new(File::open(path)?),
            dirty: writes.dirty.clone(),
        })
    }
}

impl FrozenDisk {
    pub fn from_sparse(base: ArtifactReader, path: &Path) -> Result<Self> {
        use std::os::fd::AsRawFd;
        let file = File::open(path)?;
        let length = file.metadata()?.len();
        if length != base.artifact.bytes || !length.is_multiple_of(BLOCK as u64) {
            return Err(RuntimeError::Protocol(
                "differential artifact length mismatch".into(),
            ));
        }
        let mut dirty = vec![0; (length / BLOCK as u64).div_ceil(8) as usize];
        let mut cursor = 0;
        while cursor < length {
            let data = unsafe { libc::lseek(file.as_raw_fd(), cursor as i64, libc::SEEK_DATA) };
            if data < 0 {
                let error = std::io::Error::last_os_error();
                if error.raw_os_error() == Some(libc::ENXIO) {
                    break;
                }
                return Err(error.into());
            }
            let hole = unsafe { libc::lseek(file.as_raw_fd(), data, libc::SEEK_HOLE) };
            if hole <= data {
                return Err(RuntimeError::Protocol(
                    "invalid sparse artifact extents".into(),
                ));
            }
            let start = data as u64;
            let end = (hole as u64).min(length);
            if !start.is_multiple_of(BLOCK as u64) || !end.is_multiple_of(BLOCK as u64) {
                return Err(RuntimeError::Protocol(
                    "sparse artifact requires 4 KiB extents".into(),
                ));
            }
            for block in (start / BLOCK as u64)..(end / BLOCK as u64) {
                dirty[block as usize / 8] |= 1 << (block as usize % 8);
            }
            cursor = end;
        }
        Ok(Self {
            base,
            file: Arc::new(file),
            dirty,
        })
    }
    pub async fn publish(&self, writer: &mut ChunkWriter<'_>) -> Result<Artifact> {
        if writer.tenant() != &self.base.tenant {
            return Err(RuntimeError::Protocol("overlay tenant mismatch".into()));
        }
        let mut chunks = Vec::with_capacity(self.base.artifact.chunks.len());
        for (index, base_chunk) in self.base.artifact.chunks.iter().enumerate() {
            let offset = (index * CHUNK_BYTES) as u64;
            let length = base_chunk.bytes as usize;
            let first = offset as usize / BLOCK;
            let last = (offset as usize + length).div_ceil(BLOCK);
            if !(first..last).any(|block| is_dirty(&self.dirty, block)) {
                chunks.push(base_chunk.clone());
                continue;
            }
            let mut data = self.base.read(offset, length).await?;
            let file = Arc::clone(&self.file);
            let dirty = self.dirty[first / 8..last.div_ceil(8)].to_vec();
            data = tokio::task::spawn_blocking(move || -> Result<Vec<u8>> {
                for block in first..last {
                    if is_dirty(&dirty, block - first / 8 * 8) {
                        let at = block * BLOCK - index * CHUNK_BYTES;
                        let count = BLOCK.min(length - at);
                        file.read_exact_at(&mut data[at..at + count], (block * BLOCK) as u64)?;
                    }
                }
                Ok(data)
            })
            .await
            .map_err(|_| RuntimeError::Worker)??;
            chunks.push(writer.put_chunk(Bytes::from(data)).await?);
        }
        Ok(Artifact {
            bytes: self.base.artifact.bytes,
            chunks,
        })
    }
}
fn is_dirty(bitmap: &[u8], block: usize) -> bool {
    bitmap
        .get(block / 8)
        .is_some_and(|byte| byte & (1 << (block % 8)) != 0)
}
