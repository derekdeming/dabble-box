use crate::{Result, RuntimeError};
use dabblebox_core::manifest::MemoryRange;
use dabblebox_storage::resolver::ArtifactReader;
use nix::sys::socket::{ControlMessageOwned, MsgFlags, recvmsg};
use serde::Deserialize;
use std::{
    collections::BTreeSet,
    io::IoSliceMut,
    os::fd::{AsRawFd, FromRawFd, IntoRawFd, OwnedFd},
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    io::unix::AsyncFd,
    net::{UnixListener, UnixStream},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;
use userfaultfd::{Event, Uffd};

#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct Region {
    base_host_virt_addr: u64,
    size: usize,
    offset: u64,
    page_size: usize,
    /// Firecracker 1.18 emits both fields. Despite this name, its value is bytes.
    /// Both are required and checked; this does not accept an alternate wire shape.
    page_size_kib: usize,
}
pub struct MemoryPager {
    pub worker: JoinHandle<Result<()>>,
    pub hot: Arc<Mutex<BTreeSet<u64>>>,
    stop: CancellationToken,
    failure: tokio::sync::watch::Receiver<Option<String>>,
}

impl MemoryPager {
    pub fn start(
        path: &Path,
        reader: ArtifactReader,
        uid: u32,
        deadline: Duration,
    ) -> Result<Self> {
        let listener = UnixListener::bind(path)?;
        super::filesystem::set_owner(path, uid, uid)?;
        let stop = CancellationToken::new();
        let cancelled = stop.clone();
        let hot = Arc::new(Mutex::new(BTreeSet::new()));
        let touched = hot.clone();
        let work = async move {
            let accepted = tokio::select! {_=cancelled.cancelled()=>return Ok(()),result=tokio::time::timeout(deadline,listener.accept())=>result.map_err(|_|RuntimeError::Deadline)??};
            if accepted.0.peer_cred()?.uid() != uid {
                return Err(RuntimeError::Protocol(
                    "unexpected UFFD peer identity".into(),
                ));
            }
            let (uffd, regions) = tokio::time::timeout(deadline, receive_descriptor(&accepted.0))
                .await
                .map_err(|_| RuntimeError::Deadline)??;
            validate_regions(&regions, reader.artifact.bytes)?;
            // Uffd owns this descriptor until AsyncFd drops it. No operation here
            // closes, replaces, or transfers that descriptor while registered.
            let uffd = unsafe { AsyncFd::register(uffd) }.map_err(std::io::Error::from)?;
            loop {
                let mut readiness = tokio::select! {_=cancelled.cancelled()=>return Ok(()),result=uffd.readable()=>result?};
                let address = {
                    match uffd
                        .get_ref()
                        .read_event()
                        .map_err(|e| RuntimeError::Protocol(format!("UFFD event: {e}")))?
                    {
                        Some(Event::Pagefault { addr, .. }) => Some(addr as u64),
                        None => None,
                        Some(_) => return Err(RuntimeError::Protocol(
                            "unsupported UFFD event; ballooning and memory remapping are disabled"
                                .into(),
                        )),
                    }
                };
                if address.is_none() {
                    readiness.clear_ready();
                }
                drop(readiness);
                let Some(address) = address else {
                    continue;
                };
                let page = address & !4095;
                let region = regions
                    .iter()
                    .find(|region| {
                        page >= region.base_host_virt_addr
                            && page - region.base_host_virt_addr < region.size as u64
                    })
                    .ok_or_else(|| {
                        RuntimeError::Protocol("fault outside registered memory".into())
                    })?;
                let offset = region.offset + page - region.base_host_virt_addr;
                let data = tokio::select! {_=cancelled.cancelled()=>return Ok(()),result=reader.read(offset,4096)=>result?};
                // The source slice is live; the target belongs to the received UFFD and validated region.
                let copied = match unsafe {
                    uffd.get_ref().copy(
                        data.as_ptr().cast(),
                        (page as usize as *mut u8).cast(),
                        4096,
                        true,
                    )
                } {
                    Ok(copied) => copied,
                    Err(userfaultfd::Error::CopyFailed(error)) if error as i32 == libc::EEXIST => {
                        4096
                    }
                    Err(error) => {
                        return Err(RuntimeError::Protocol(format!("UFFD copy: {error}")));
                    }
                };
                if copied != 4096 {
                    return Err(RuntimeError::Protocol("partial UFFD page copy".into()));
                }
                let mut hot = touched.lock().map_err(|_| RuntimeError::Worker)?;
                if hot.len() < 4096 {
                    hot.insert(offset);
                }
            }
        };
        let (failed, failure) = tokio::sync::watch::channel(None);
        let worker = tokio::spawn(async move {
            let result = work.await;
            if let Err(error) = &result {
                tracing::error!(error=%error, "memory pager failed");
                let _ = failed.send(Some(error.to_string()));
            }
            result
        });
        Ok(Self {
            worker,
            hot,
            stop,
            failure,
        })
    }
    pub async fn failed(&self) -> RuntimeError {
        let mut failure = self.failure.clone();
        loop {
            if let Some(message) = failure.borrow().clone() {
                return RuntimeError::Protocol(format!("memory pager failed: {message}"));
            }
            if failure.changed().await.is_err() {
                return RuntimeError::Worker;
            }
        }
    }
    pub fn hot_ranges(&self) -> Result<Vec<MemoryRange>> {
        Ok(self
            .hot
            .lock()
            .map_err(|_| RuntimeError::Worker)?
            .iter()
            .map(|offset| MemoryRange {
                offset: *offset,
                bytes: 4096,
            })
            .collect())
    }
    pub async fn stop(self) -> Result<()> {
        self.stop.cancel();
        self.worker.await.map_err(|_| RuntimeError::Worker)?
    }
}

fn validate_regions(regions: &[Region], bytes: u64) -> Result<()> {
    if regions.is_empty() || regions.len() > 64 {
        return Err(RuntimeError::Protocol("invalid memory region count".into()));
    }
    let mut ordered = regions.to_vec();
    ordered.sort_by_key(|region| region.offset);
    let mut end = 0;
    for region in &ordered {
        if region.page_size != 4096
            || region.page_size_kib != region.page_size
            || region.size == 0
            || !region.size.is_multiple_of(4096)
            || !region.base_host_virt_addr.is_multiple_of(4096)
            || region.offset != end
            || region
                .base_host_virt_addr
                .checked_add(region.size as u64)
                .is_none()
        {
            return Err(RuntimeError::Protocol("unsupported memory layout".into()));
        }
        end = end
            .checked_add(region.size as u64)
            .ok_or_else(|| RuntimeError::Protocol("memory layout overflow".into()))?;
    }
    if end != bytes {
        return Err(RuntimeError::Protocol(
            "memory layout differs from manifest".into(),
        ));
    }
    ordered.sort_by_key(|region| region.base_host_virt_addr);
    if ordered
        .windows(2)
        .any(|pair| pair[0].base_host_virt_addr + pair[0].size as u64 > pair[1].base_host_virt_addr)
    {
        return Err(RuntimeError::Protocol("overlapping memory regions".into()));
    }
    Ok(())
}

async fn receive_descriptor(stream: &UnixStream) -> Result<(Uffd, Vec<Region>)> {
    let mut payload = Vec::new();
    let mut received: Option<OwnedFd> = None;
    loop {
        stream.readable().await?;
        let packet = stream.try_io(tokio::io::Interest::READABLE, || {
            let mut bytes = [0; 8192];
            let mut vectors = [IoSliceMut::new(&mut bytes)];
            let mut control = nix::cmsg_space!([i32; 4]);
            let message = recvmsg::<()>(
                stream.as_raw_fd(),
                &mut vectors,
                Some(&mut control),
                MsgFlags::MSG_DONTWAIT | MsgFlags::MSG_CMSG_CLOEXEC,
            )
            .map_err(std::io::Error::from)?;
            let count = message.bytes;
            let truncated = message
                .flags
                .intersects(MsgFlags::MSG_CTRUNC | MsgFlags::MSG_TRUNC);
            let mut descriptors = Vec::new();
            for control in message.cmsgs().map_err(std::io::Error::from)? {
                if let ControlMessageOwned::ScmRights(fds) = control {
                    for fd in fds {
                        descriptors.push(unsafe { OwnedFd::from_raw_fd(fd) });
                    }
                }
            }
            if truncated {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "truncated UFFD message",
                ));
            }
            Ok((bytes[..count].to_vec(), descriptors))
        });
        let (bytes, mut descriptors) = match packet {
            Ok(packet) => packet,
            Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(error) => return Err(error.into()),
        };
        if bytes.is_empty() {
            return Err(RuntimeError::Protocol(
                "UFFD socket closed during setup".into(),
            ));
        }
        if descriptors.len() > 1 || (!descriptors.is_empty() && received.is_some()) {
            return Err(RuntimeError::Protocol(
                "expected exactly one UFFD descriptor".into(),
            ));
        }
        if let Some(fd) = descriptors.pop() {
            received = Some(fd);
        }
        if payload.len() + bytes.len() > 64 * 1024 {
            return Err(RuntimeError::Protocol(
                "UFFD setup message too large".into(),
            ));
        }
        payload.extend(bytes);
        match serde_json::from_slice::<Vec<Region>>(&payload) {
            Ok(regions) => {
                let fd = received
                    .ok_or_else(|| RuntimeError::Protocol("UFFD descriptor missing".into()))?;
                if unsafe { libc::fcntl(fd.as_raw_fd(), libc::F_SETFL, libc::O_NONBLOCK) } < 0 {
                    return Err(std::io::Error::last_os_error().into());
                }
                return Ok((unsafe { Uffd::from_raw_fd(fd.into_raw_fd()) }, regions));
            }
            Err(error) if error.is_eof() => continue,
            Err(error) => return Err(error.into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{Region, validate_regions};

    #[test]
    fn pinned_firecracker_wire_fields_are_bytes_and_must_agree()
    -> Result<(), Box<dyn std::error::Error>> {
        let payload = br#"[{"base_host_virt_addr":4096,"size":8192,"offset":0,"page_size":4096,"page_size_kib":4096}]"#;
        let mut regions: Vec<Region> = serde_json::from_slice(payload)?;
        validate_regions(&regions, 8192)?;
        regions[0].page_size_kib = 4;
        assert!(validate_regions(&regions, 8192).is_err());
        Ok(())
    }
}
