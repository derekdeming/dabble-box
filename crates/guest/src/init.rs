use crate::config::GuestConfig;
use dabblebox_runtime::{Result, RuntimeError};
use std::{ffi::CString, path::Path};

fn mount(source: &str, target: &str, kind: &str, flags: libc::c_ulong, data: &str) -> Result<()> {
    std::fs::create_dir_all(target)?;
    let source =
        CString::new(source).map_err(|_| RuntimeError::Configuration("mount source".into()))?;
    let target =
        CString::new(target).map_err(|_| RuntimeError::Configuration("mount target".into()))?;
    let kind = CString::new(kind).map_err(|_| RuntimeError::Configuration("mount type".into()))?;
    let data =
        CString::new(data).map_err(|_| RuntimeError::Configuration("mount options".into()))?;
    if unsafe {
        libc::mount(
            source.as_ptr(),
            target.as_ptr(),
            kind.as_ptr(),
            flags,
            data.as_ptr().cast(),
        )
    } != 0
    {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
/// Runs before the async runtime, and only when this binary is the guest's PID 1.
pub fn initialize(config: &GuestConfig) -> Result<()> {
    if std::process::id() != 1 {
        return Err(RuntimeError::Configuration(
            "the guest agent must run as PID 1 inside its VM".into(),
        ));
    }
    mount(
        "proc",
        "/proc",
        "proc",
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        "",
    )?;
    mount(
        "sysfs",
        "/sys",
        "sysfs",
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        "",
    )?;
    mount("devtmpfs", "/dev", "devtmpfs", libc::MS_NOSUID, "")?;
    mount(
        "tmpfs",
        "/run",
        "tmpfs",
        libc::MS_NOSUID | libc::MS_NODEV,
        "mode=755,size=32m",
    )?;
    mount(
        "cgroup2",
        "/sys/fs/cgroup",
        "cgroup2",
        libc::MS_NOSUID | libc::MS_NODEV | libc::MS_NOEXEC,
        "",
    )?;
    std::fs::write("/sys/fs/cgroup/cgroup.subtree_control", "+pids")?;
    std::fs::create_dir("/sys/fs/cgroup/workloads")?;
    std::fs::write(
        "/sys/fs/cgroup/workloads/pids.max",
        config.maximum_processes.to_string(),
    )?;
    std::fs::write("/sys/fs/cgroup/workloads/cgroup.subtree_control", "+pids")?;
    // A private loopback interface is sufficient for the guest HTTP proxy and warm services.
    let status = std::process::Command::new("/sbin/ip")
        .args(["link", "set", "lo", "up"])
        .status()?;
    if !status.success() {
        return Err(RuntimeError::Configuration(
            "guest loopback setup failed".into(),
        ));
    }
    if config.layered {
        let mut lower = Vec::new();
        for index in 0..4 {
            let target = format!("/run/dabblebox/layers/{index}");
            mount(
                &format!("/dev/pmem{index}"),
                &target,
                "erofs",
                libc::MS_RDONLY,
                "dax",
            )?;
            lower.push(target);
        }
        std::fs::create_dir_all("/var/lib/dabblebox/upper")?;
        std::fs::create_dir_all("/var/lib/dabblebox/work")?;
        lower.reverse();
        mount(
            "overlay",
            "/run/dabblebox/root",
            "overlay",
            0,
            &format!(
                "lowerdir={},upperdir=/var/lib/dabblebox/upper,workdir=/var/lib/dabblebox/work,index=off,metacopy=off",
                lower.join(":")
            ),
        )?;
        for source in ["/dev", "/proc"] {
            let target = format!("/run/dabblebox/root{source}");
            mount(source, &target, "", libc::MS_BIND | libc::MS_REC, "")?;
        }
    }
    let workspace = config.command_root().join(&config.workspace);
    std::fs::create_dir_all(&workspace)?;
    owner(&workspace, config.workload_uid, config.workload_gid)?;
    Ok(())
}
pub fn owner(path: &Path, uid: u32, gid: u32) -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let path = CString::new(path.as_os_str().as_bytes())
        .map_err(|_| RuntimeError::Configuration("ownership path".into()))?;
    if unsafe { libc::chown(path.as_ptr(), uid, gid) } != 0 {
        return Err(std::io::Error::last_os_error().into());
    }
    Ok(())
}
