use crate::config::GuestConfig;
use dabblebox_core::protocol::ExecRequest;
use dabblebox_runtime::{Result, RuntimeError};
use std::{ffi::CString, fs::File, os::fd::AsRawFd, path::PathBuf, sync::Arc, time::Duration};
use tokio::process::Command;
use uuid::Uuid;

pub struct ProcessGroup {
    pub path: PathBuf,
}
impl ProcessGroup {
    pub async fn create(id: Uuid, maximum: u32) -> Result<Self> {
        let path = PathBuf::from("/sys/fs/cgroup/workloads").join(id.to_string());
        tokio::fs::create_dir(&path).await?;
        tokio::fs::write(path.join("pids.max"), maximum.to_string()).await?;
        Ok(Self { path })
    }
    pub async fn cleanup(self) -> Result<()> {
        tokio::fs::write(self.path.join("cgroup.kill"), "1").await?;
        let until = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            let events = tokio::fs::read_to_string(self.path.join("cgroup.events")).await?;
            if events.lines().any(|line| line == "populated 0") {
                break;
            }
            if tokio::time::Instant::now() >= until {
                return Err(RuntimeError::Deadline);
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::fs::remove_dir(self.path).await?;
        Ok(())
    }
}

pub async fn command(
    request: &ExecRequest,
    config: &GuestConfig,
    group: Option<&ProcessGroup>,
) -> Result<Command> {
    request.validate()?;
    let root = CString::new(config.command_root().as_os_str().as_encoded_bytes())
        .map_err(|_| RuntimeError::Configuration("command root".into()))?;
    let cwd = CString::new(format!("/{}", request.directory))
        .map_err(|_| RuntimeError::Configuration("command directory".into()))?;
    let file = if let Some(group) = group {
        let path = group.path.join("cgroup.procs");
        Some(
            tokio::task::spawn_blocking(move || std::fs::OpenOptions::new().write(true).open(path))
                .await
                .map_err(|_| RuntimeError::Worker)??,
        )
    } else {
        None
    };
    let uid = config.workload_uid;
    let gid = config.workload_gid;
    let mut command = Command::new(&request.argv[0]);
    command
        .args(&request.argv[1..])
        .env_clear()
        .env("PATH", "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin")
        .env("HOME", "/home/sandbox")
        .env("USER", "sandbox")
        .env("LOGNAME", "sandbox")
        .envs(&request.env)
        .env("HTTP_PROXY", "http://127.0.0.1:18080")
        .env("HTTPS_PROXY", "http://127.0.0.1:18080")
        .env("http_proxy", "http://127.0.0.1:18080")
        .env("https_proxy", "http://127.0.0.1:18080");
    // All data is prepared before fork. Only async-signal-safe syscalls run here.
    unsafe {
        command.pre_exec(move || {
            if let Some(file) = &file
                && libc::write(file.as_raw_fd(), b"0".as_ptr().cast(), 1) != 1
            {
                return Err(std::io::Error::last_os_error());
            }
            if libc::chroot(root.as_ptr()) != 0
                || libc::chdir(cwd.as_ptr()) != 0
                || libc::setgroups(0, std::ptr::null()) != 0
                || libc::setgid(gid) != 0
                || libc::setuid(uid) != 0
                || libc::prctl(libc::PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0
            {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }
    Ok(command)
}

pub async fn freeze(frozen: bool, deadline: Duration) -> Result<()> {
    tokio::fs::write(
        "/sys/fs/cgroup/workloads/cgroup.freeze",
        if frozen { "1" } else { "0" },
    )
    .await?;
    let until = tokio::time::Instant::now() + deadline;
    loop {
        let events = tokio::fs::read_to_string("/sys/fs/cgroup/workloads/cgroup.events").await?;
        if events
            .lines()
            .any(|line| line == if frozen { "frozen 1" } else { "frozen 0" })
        {
            return Ok(());
        }
        if tokio::time::Instant::now() >= until {
            return Err(RuntimeError::Deadline);
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}
pub async fn flush_filesystem(config: Arc<GuestConfig>) -> Result<()> {
    tokio::task::spawn_blocking(move || -> Result<()> {
        let file = File::open(config.command_root())?;
        if unsafe { libc::syncfs(file.as_raw_fd()) } != 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        Ok(())
    })
    .await
    .map_err(|_| RuntimeError::Worker)?
}
