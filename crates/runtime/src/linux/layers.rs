use crate::{Result, RuntimeError};
use dabblebox_core::{CHUNK_BYTES, TenantId, manifest::Artifact};
use dabblebox_storage::resolver::{ArtifactReader, ChunkResolver};
use fuser::{
    FileAttr, FileType, Filesystem, KernelConfig, MountOption, Notifier, ReplyAttr, ReplyData,
    ReplyDirectory, ReplyEntry, ReplyOpen, Request, Session, SessionUnmounter,
};
use std::{
    collections::BTreeMap,
    ffi::OsStr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::{Duration, UNIX_EPOCH},
};

const TTL: Duration = Duration::from_secs(1);
struct Entry {
    inode: u64,
    reader: ArtifactReader,
    leases: usize,
}
struct Entries {
    by_name: BTreeMap<String, Entry>,
    by_inode: BTreeMap<u64, String>,
    next_inode: u64,
}
pub struct LayerCatalog {
    entries: Mutex<Entries>,
    notifier: Mutex<Option<Notifier>>,
    root: PathBuf,
    maximum: usize,
}
pub struct LayerLease {
    pub path: PathBuf,
    name: String,
    catalog: Arc<LayerCatalog>,
}
pub struct LayerMount {
    pub catalog: Arc<LayerCatalog>,
    unmount: SessionUnmounter,
    worker: std::thread::JoinHandle<std::io::Result<()>>,
    reads: tokio_util::task::TaskTracker,
    stop: tokio_util::sync::CancellationToken,
}

impl LayerCatalog {
    pub fn acquire(
        self: &Arc<Self>,
        tenant: TenantId,
        artifact: Artifact,
        resolver: Arc<ChunkResolver>,
    ) -> Result<LayerLease> {
        artifact.validate()?;
        let id = resolver
            .keys
            .tenant(&tenant)?
            .id(3, &serde_json::to_vec(&artifact)?)?;
        let name = format!("{tenant}-{id}.erofs");
        let mut entries = self.entries.lock().map_err(|_| RuntimeError::Worker)?;
        if let Some(entry) = entries.by_name.get_mut(&name) {
            entry.leases += 1;
        } else {
            if entries.by_name.len() >= self.maximum {
                return Err(RuntimeError::Configuration(
                    "immutable layer catalog is full".into(),
                ));
            }
            let inode = entries.next_inode;
            entries.next_inode = inode.checked_add(1).ok_or(RuntimeError::Worker)?;
            entries.by_inode.insert(inode, name.clone());
            entries.by_name.insert(
                name.clone(),
                Entry {
                    inode,
                    reader: ArtifactReader::new(tenant, artifact, resolver)?,
                    leases: 1,
                },
            );
        }
        Ok(LayerLease {
            path: self.root.join(&name),
            name,
            catalog: self.clone(),
        })
    }
    fn reader(&self, inode: u64) -> Result<Option<ArtifactReader>> {
        let entries = self.entries.lock().map_err(|_| RuntimeError::Worker)?;
        Ok(entries
            .by_inode
            .get(&inode)
            .and_then(|name| entries.by_name.get(name))
            .map(|entry| entry.reader.clone()))
    }
}
impl Drop for LayerLease {
    fn drop(&mut self) {
        let removed = if let Ok(mut entries) = self.catalog.entries.lock() {
            if let Some(entry) = entries.by_name.get_mut(&self.name) {
                entry.leases = entry.leases.saturating_sub(1);
                if entry.leases == 0 {
                    let inode = entry.inode;
                    entries.by_name.remove(&self.name);
                    entries.by_inode.remove(&inode);
                    true
                } else {
                    false
                }
            } else {
                false
            }
        } else {
            false
        };
        if removed
            && let Ok(notifier) = self.catalog.notifier.lock()
            && let Some(notifier) = notifier.as_ref()
            && let Err(error) = notifier.inval_entry(1, OsStr::new(&self.name))
        {
            tracing::warn!(error=%error,"layer directory invalidation failed");
        }
    }
}
impl LayerMount {
    pub async fn start(root: PathBuf, maximum: usize) -> Result<Self> {
        if maximum == 0 || maximum > 65536 {
            return Err(RuntimeError::Configuration(
                "invalid layer catalog limit".into(),
            ));
        }
        tokio::fs::create_dir_all(&root).await?;
        let catalog = Arc::new(LayerCatalog {
            entries: Mutex::new(Entries {
                by_name: BTreeMap::new(),
                by_inode: BTreeMap::new(),
                next_inode: 2,
            }),
            notifier: Mutex::new(None),
            root: root.clone(),
            maximum,
        });
        let owned = catalog.clone();
        let runtime = tokio::runtime::Handle::current();
        let reads = tokio_util::task::TaskTracker::new();
        let stop = tokio_util::sync::CancellationToken::new();
        let tracked = reads.clone();
        let cancelled = stop.clone();
        let (unmount, worker) = tokio::task::spawn_blocking(move || -> Result<_> {
            let fs = LayerFilesystem {
                catalog: owned.clone(),
                runtime,
                reads: tracked,
                stop: cancelled,
                slots: Arc::new(tokio::sync::Semaphore::new(64)),
            };
            let mut session = Session::new(
                fs,
                &root,
                &[
                    MountOption::RO,
                    MountOption::AllowOther,
                    MountOption::DefaultPermissions,
                    MountOption::NoExec,
                    MountOption::NoSuid,
                    MountOption::NoDev,
                    MountOption::FSName("dabblebox-layers".into()),
                ],
            )?;
            *owned.notifier.lock().map_err(|_| RuntimeError::Worker)? = Some(session.notifier());
            let unmount = session.unmount_callable();
            let worker = std::thread::Builder::new()
                .name("dabblebox-layers".into())
                .spawn(move || session.run())?;
            Ok((unmount, worker))
        })
        .await
        .map_err(|_| RuntimeError::Worker)??;
        Ok(Self {
            catalog,
            unmount,
            worker,
            reads,
            stop,
        })
    }
    pub fn is_finished(&self) -> bool {
        self.worker.is_finished()
    }
    pub async fn stop(mut self) -> Result<()> {
        self.stop.cancel();
        let reads = self.reads.clone();
        let outcome = tokio::task::spawn_blocking(move || -> Result<()> {
            self.unmount.unmount()?;
            self.worker.join().map_err(|_| RuntimeError::Worker)??;
            Ok(())
        })
        .await
        .map_err(|_| RuntimeError::Worker)?;
        reads.close();
        reads.wait().await;
        outcome
    }
}

struct LayerFilesystem {
    catalog: Arc<LayerCatalog>,
    runtime: tokio::runtime::Handle,
    reads: tokio_util::task::TaskTracker,
    stop: tokio_util::sync::CancellationToken,
    slots: Arc<tokio::sync::Semaphore>,
}
fn attributes(inode: u64, size: u64) -> FileAttr {
    FileAttr {
        ino: inode,
        size,
        blocks: size.div_ceil(512),
        atime: UNIX_EPOCH,
        mtime: UNIX_EPOCH,
        ctime: UNIX_EPOCH,
        crtime: UNIX_EPOCH,
        kind: if inode == 1 {
            FileType::Directory
        } else {
            FileType::RegularFile
        },
        perm: if inode == 1 { 0o555 } else { 0o444 },
        nlink: 1,
        uid: 0,
        gid: 0,
        rdev: 0,
        blksize: 4096,
        flags: 0,
    }
}
impl Filesystem for LayerFilesystem {
    fn init(
        &mut self,
        _: &Request,
        config: &mut KernelConfig,
    ) -> std::result::Result<(), libc::c_int> {
        config
            .set_max_readahead(128 * 1024)
            .map_err(|_| libc::EINVAL)?;
        Ok(())
    }
    fn lookup(&mut self, _: &Request, parent: u64, name: &OsStr, reply: ReplyEntry) {
        if parent != 1 {
            reply.error(libc::ENOENT);
            return;
        }
        match self.catalog.entries.lock() {
            Ok(entries) => match name.to_str().and_then(|name| entries.by_name.get(name)) {
                Some(entry) => reply.entry(
                    &TTL,
                    &attributes(entry.inode, entry.reader.artifact.bytes),
                    0,
                ),
                None => reply.error(libc::ENOENT),
            },
            Err(_) => reply.error(libc::EIO),
        }
    }
    fn getattr(&mut self, _: &Request, inode: u64, _: Option<u64>, reply: ReplyAttr) {
        if inode == 1 {
            reply.attr(&TTL, &attributes(1, 0));
            return;
        }
        match self.catalog.reader(inode) {
            Ok(Some(reader)) => reply.attr(&TTL, &attributes(inode, reader.artifact.bytes)),
            Ok(None) => reply.error(libc::ENOENT),
            Err(_) => reply.error(libc::EIO),
        }
    }
    fn open(&mut self, _: &Request, inode: u64, flags: i32, reply: ReplyOpen) {
        if flags & libc::O_ACCMODE != libc::O_RDONLY {
            reply.error(libc::EROFS);
            return;
        }
        match self.catalog.reader(inode) {
            // Content-addressed files never change. Reopening one for another VM
            // must keep the same cached pages instead of invalidating shared data.
            Ok(Some(_)) => reply.opened(inode, fuser::consts::FOPEN_KEEP_CACHE),
            Ok(None) => reply.error(libc::ENOENT),
            Err(_) => reply.error(libc::EIO),
        }
    }
    fn read(
        &mut self,
        _: &Request,
        inode: u64,
        _: u64,
        offset: i64,
        size: u32,
        _: i32,
        _: Option<u64>,
        reply: ReplyData,
    ) {
        if offset < 0 || size as usize > CHUNK_BYTES {
            reply.error(libc::EINVAL);
            return;
        }
        let reader = match self.catalog.reader(inode) {
            Ok(Some(reader)) => reader,
            Ok(None) => {
                reply.error(libc::ENOENT);
                return;
            }
            Err(_) => {
                reply.error(libc::EIO);
                return;
            }
        };
        let offset = offset as u64;
        if offset >= reader.artifact.bytes {
            reply.data(&[]);
            return;
        }
        let count = u64::from(size).min(reader.artifact.bytes - offset) as usize;
        let Ok(permit) = self.slots.clone().try_acquire_owned() else {
            reply.error(libc::EAGAIN);
            return;
        };
        let stop = self.stop.clone();
        // Replies may finish out of order. The mount owns all workers, and each read
        // is bounded independently so one cold file does not block every VM.
        self.reads.spawn_on(async move {
            let _permit = permit;
            let result = tokio::select! { _ = stop.cancelled() => { reply.error(libc::EIO); return; }, result = reader.read(offset, count) => result };
            match result {
                Ok(data) if data.len() == count => reply.data(&data),
                Ok(_) => reply.error(libc::EIO),
                Err(error) => { tracing::warn!(error=%error, inode, "immutable layer hydration failed"); reply.error(libc::EIO); }
            }
        }, &self.runtime);
    }
    fn readdir(&mut self, _: &Request, inode: u64, _: u64, offset: i64, mut reply: ReplyDirectory) {
        if inode != 1 || offset < 0 {
            reply.error(libc::ENOENT);
            return;
        }
        let entries = match self.catalog.entries.lock() {
            Ok(entries) => entries,
            Err(_) => {
                reply.error(libc::EIO);
                return;
            }
        };
        let files = std::iter::once((1, FileType::Directory, "."))
            .chain(std::iter::once((1, FileType::Directory, "..")))
            .chain(
                entries
                    .by_name
                    .iter()
                    .map(|(name, entry)| (entry.inode, FileType::RegularFile, name.as_str())),
            );
        for (index, (inode, kind, name)) in files.enumerate().skip(offset as usize) {
            if reply.add(inode, (index + 1) as i64, kind, name) {
                break;
            }
        }
        reply.ok();
    }
}
