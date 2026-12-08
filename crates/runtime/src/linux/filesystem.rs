use crate::{Result, RuntimeError};
use std::{
    ffi::CString,
    fs::OpenOptions,
    os::{fd::AsRawFd, unix::ffi::OsStrExt},
    path::Path,
};

pub fn reflink(source: &Path, destination: &Path) -> Result<()> {
    let source = OpenOptions::new().read(true).open(source)?;
    let destination = OpenOptions::new()
        .create_new(true)
        .read(true)
        .write(true)
        .open(destination)?;
    // Linux FICLONE. Both descriptors remain owned for the duration of the ioctl.
    let result =
        unsafe { libc::ioctl(destination.as_raw_fd(), 0x4004_9409_u64, source.as_raw_fd()) };
    if result != 0 {
        return Err(RuntimeError::Io(std::io::Error::last_os_error()));
    }
    Ok(())
}
pub fn bind_mount(source: &Path, destination: &Path, read_only: bool) -> Result<()> {
    let source = CString::new(source.as_os_str().as_bytes())
        .map_err(|_| RuntimeError::Configuration("invalid mount source".into()))?;
    let target = CString::new(destination.as_os_str().as_bytes())
        .map_err(|_| RuntimeError::Configuration("invalid mount target".into()))?;
    // Pointers reference NUL-terminated paths; only an existing file is bound.
    if unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            std::ptr::null(),
            libc::MS_BIND,
            std::ptr::null(),
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    if read_only
        && unsafe {
            libc::mount(
                std::ptr::null(),
                target.as_ptr(),
                std::ptr::null(),
                libc::MS_BIND | libc::MS_REMOUNT | libc::MS_RDONLY,
                std::ptr::null(),
            )
        } != 0
    {
        let error = std::io::Error::last_os_error();
        unsafe {
            libc::umount2(target.as_ptr(), 0);
        }
        return Err(error.into());
    }
    Ok(())
}
pub fn unmount(path: &Path) -> Result<()> {
    let target = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| RuntimeError::Configuration("invalid unmount path".into()))?;
    if unsafe { libc::umount2(target.as_ptr(), 0) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
pub fn set_owner(path: &Path, uid: u32, gid: u32) -> Result<()> {
    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| RuntimeError::Configuration("invalid ownership path".into()))?;
    if unsafe { libc::chown(path.as_ptr(), uid, gid) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
pub fn require_host_features() -> Result<()> {
    for (path, feature) in [
        ("/dev/kvm", "KVM"),
        ("/dev/userfaultfd", "userfaultfd"),
        ("/dev/ublk-control", "ublk"),
        ("/dev/fuse", "FUSE"),
        ("/sys/fs/cgroup/cgroup.controllers", "cgroup v2"),
    ] {
        if !Path::new(path).exists() {
            return Err(RuntimeError::Unsupported(feature));
        }
    }
    Ok(())
}
