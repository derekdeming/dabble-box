use dabblebox_core::policy::relative_path;
use dabblebox_runtime::{Result, RuntimeError};
use std::{
    ffi::CString,
    fs::File,
    io::{Read, Write},
    os::fd::{AsRawFd, FromRawFd},
    path::Path,
};
use uuid::Uuid;

#[repr(C)]
struct OpenHow {
    flags: u64,
    mode: u64,
    resolve: u64,
}
fn open_beneath(root: &File, path: &str, flags: i32) -> Result<File> {
    relative_path(path)?;
    let path =
        CString::new(path).map_err(|_| RuntimeError::Protocol("invalid file path".into()))?;
    let how = OpenHow {
        flags: (flags | libc::O_CLOEXEC) as u64,
        mode: 0,
        resolve: 0x08 | 0x04 | 0x02,
    };
    // openat2 confines all lookup to the owned workspace descriptor and rejects symlinks.
    let fd = unsafe {
        libc::syscall(
            libc::SYS_openat2,
            root.as_raw_fd(),
            path.as_ptr(),
            &how,
            std::mem::size_of::<OpenHow>(),
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(unsafe { File::from_raw_fd(fd as i32) })
}
pub fn read(root: &Path, path: &str, limit: usize) -> Result<Vec<u8>> {
    if limit == 0 || limit > 4 * 1024 * 1024 {
        return Err(RuntimeError::Protocol(
            "file read limit must be within 4 MiB".into(),
        ));
    }
    let directory = File::open(root)?;
    let file = open_beneath(&directory, path, libc::O_RDONLY)?;
    let metadata = file.metadata()?;
    if !metadata.is_file() || metadata.len() > limit as u64 {
        return Err(RuntimeError::Protocol(
            "file is not regular or exceeds its read limit".into(),
        ));
    }
    let mut data = Vec::new();
    file.take(limit as u64 + 1).read_to_end(&mut data)?;
    if data.len() > limit {
        return Err(RuntimeError::Protocol(
            "file grew beyond the read limit".into(),
        ));
    }
    Ok(data)
}
pub fn write(root: &Path, path: &str, data: &[u8], uid: u32, gid: u32) -> Result<()> {
    if data.len() > 4 * 1024 * 1024 {
        return Err(RuntimeError::Protocol("file write exceeds 4 MiB".into()));
    }
    let path = relative_path(path)?;
    let root = File::open(root)?;
    let parent = match path.parent().filter(|path| !path.as_os_str().is_empty()) {
        Some(parent) => open_beneath(
            &root,
            parent
                .to_str()
                .ok_or_else(|| RuntimeError::Protocol("file path is not UTF8".into()))?,
            libc::O_RDONLY | libc::O_DIRECTORY,
        )?,
        None => root,
    };
    let filename = CString::new(
        path.file_name()
            .ok_or_else(|| RuntimeError::Protocol("file name missing".into()))?
            .as_encoded_bytes(),
    )
    .map_err(|_| RuntimeError::Protocol("file name".into()))?;
    let temporary = CString::new(format!(".dabblebox-{}.partial", Uuid::new_v4()))
        .map_err(|_| RuntimeError::Worker)?;
    let fd = unsafe {
        libc::openat(
            parent.as_raw_fd(),
            temporary.as_ptr(),
            libc::O_WRONLY | libc::O_CREAT | libc::O_EXCL | libc::O_NOFOLLOW | libc::O_CLOEXEC,
            0o600,
        )
    };
    if fd < 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    let mut file = unsafe { File::from_raw_fd(fd) };
    let outcome = (|| -> Result<()> {
        file.write_all(data)?;
        file.sync_all()?;
        if unsafe { libc::fchown(file.as_raw_fd(), uid, gid) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if unsafe {
            libc::renameat(
                parent.as_raw_fd(),
                temporary.as_ptr(),
                parent.as_raw_fd(),
                filename.as_ptr(),
            )
        } != 0
        {
            return Err(std::io::Error::last_os_error().into());
        }
        parent.sync_all()?;
        Ok(())
    })();
    if outcome.is_err() {
        unsafe {
            libc::unlinkat(parent.as_raw_fd(), temporary.as_ptr(), 0);
        }
    }
    outcome
}
