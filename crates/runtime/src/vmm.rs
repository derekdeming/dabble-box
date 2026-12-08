use crate::{Result, RuntimeError};
use dabblebox_core::protocol::SnapshotKind;
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    time::Duration,
};

#[derive(Clone)]
pub struct Firecracker {
    client: reqwest::Client,
}
#[derive(Serialize)]
struct MachineConfig {
    vcpu_count: u8,
    mem_size_mib: u32,
    track_dirty_pages: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    cpu_template: Option<String>,
}
#[derive(Serialize)]
struct BootSource<'a> {
    kernel_image_path: &'a str,
    boot_args: &'a str,
}
#[derive(Serialize)]
struct Drive<'a> {
    drive_id: &'a str,
    path_on_host: &'a str,
    is_root_device: bool,
    is_read_only: bool,
    cache_type: &'a str,
    io_engine: &'a str,
}
#[derive(Serialize)]
struct Pmem<'a> {
    id: String,
    path_on_host: &'a str,
    read_only: bool,
    root_device: bool,
}
#[derive(Serialize)]
struct Vsock<'a> {
    guest_cid: u32,
    uds_path: &'a str,
}
#[derive(Serialize)]
struct Action<'a> {
    action_type: &'a str,
}
#[derive(Serialize)]
struct VmState<'a> {
    state: &'a str,
}
#[derive(Serialize)]
struct SnapshotCreate<'a> {
    snapshot_type: &'a str,
    snapshot_path: &'a str,
    mem_file_path: &'a str,
}
#[derive(Serialize)]
struct MemoryBackend<'a> {
    backend_type: &'a str,
    backend_path: &'a str,
}
#[derive(Serialize)]
struct SnapshotLoad<'a> {
    snapshot_path: &'a str,
    mem_backend: MemoryBackend<'a>,
    enable_diff_snapshots: bool,
    resume_vm: bool,
}
#[derive(Deserialize)]
struct Version {
    firecracker_version: String,
}

impl Firecracker {
    pub fn new(socket: PathBuf, deadline: Duration) -> Result<Self> {
        let client = reqwest::Client::builder()
            .unix_socket(socket)
            .timeout(deadline)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(RuntimeError::Http)?;
        Ok(Self { client })
    }
    async fn request<T: Serialize>(
        &self,
        method: reqwest::Method,
        path: &str,
        value: &T,
    ) -> Result<()> {
        let response = self
            .client
            .request(method, format!("http://localhost{path}"))
            .json(value)
            .send()
            .await
            .map_err(RuntimeError::Http)?;
        if !response.status().is_success() {
            return Err(RuntimeError::Vmm(response.status().as_u16()));
        }
        Ok(())
    }
    pub async fn version(&self) -> Result<String> {
        let response = self
            .client
            .get("http://localhost/version")
            .send()
            .await
            .map_err(RuntimeError::Http)?;
        if !response.status().is_success() {
            return Err(RuntimeError::Vmm(response.status().as_u16()));
        }
        if response.content_length().is_some_and(|n| n > 4096) {
            return Err(RuntimeError::Protocol(
                "oversized VMM version response".into(),
            ));
        }
        Ok(response
            .json::<Version>()
            .await
            .map_err(RuntimeError::Http)?
            .firecracker_version)
    }
    pub async fn configure(
        &self,
        vcpus: u8,
        memory_mib: u32,
        cpu_template: Option<String>,
        layer_paths: &[String],
    ) -> Result<()> {
        self.request(
            reqwest::Method::PUT,
            "/machine-config",
            &MachineConfig {
                vcpu_count: vcpus,
                mem_size_mib: memory_mib,
                track_dirty_pages: true,
                cpu_template,
            },
        )
        .await?;
        self.request(reqwest::Method::PUT,"/boot-source",&BootSource {kernel_image_path:"/kernel",boot_args:"console=ttyS0 reboot=k panic=1 pci=off root=/dev/vda rw init=/sbin/dabblebox-init"}).await?;
        self.request(
            reqwest::Method::PUT,
            "/drives/root",
            &Drive {
                drive_id: "root",
                path_on_host: "/disk",
                is_root_device: true,
                is_read_only: false,
                cache_type: "Writeback",
                io_engine: "Async",
            },
        )
        .await?;
        for (index, path) in layer_paths.iter().enumerate() {
            self.request(
                reqwest::Method::PUT,
                &format!("/pmem/layer{index}"),
                &Pmem {
                    id: format!("layer{index}"),
                    path_on_host: path,
                    read_only: true,
                    root_device: false,
                },
            )
            .await?;
        }
        self.request(
            reqwest::Method::PUT,
            "/vsock",
            &Vsock {
                guest_cid: 3,
                uds_path: "/vsock",
            },
        )
        .await
    }
    pub async fn start(&self) -> Result<()> {
        self.request(
            reqwest::Method::PUT,
            "/actions",
            &Action {
                action_type: "InstanceStart",
            },
        )
        .await
    }
    pub async fn pause(&self) -> Result<()> {
        self.request(reqwest::Method::PATCH, "/vm", &VmState { state: "Paused" })
            .await
    }
    pub async fn resume(&self) -> Result<()> {
        self.request(reqwest::Method::PATCH, "/vm", &VmState { state: "Resumed" })
            .await
    }
    pub async fn capture(&self, kind: SnapshotKind, state: &str, memory: &str) -> Result<()> {
        self.request(
            reqwest::Method::PUT,
            "/snapshot/create",
            &SnapshotCreate {
                snapshot_type: match kind {
                    SnapshotKind::Full => "Full",
                    SnapshotKind::Differential => "Diff",
                },
                snapshot_path: state,
                mem_file_path: memory,
            },
        )
        .await
    }
    pub async fn restore(&self, state: &str, memory: &str, lazy: bool) -> Result<()> {
        self.request(
            reqwest::Method::PUT,
            "/snapshot/load",
            &SnapshotLoad {
                snapshot_path: state,
                mem_backend: MemoryBackend {
                    backend_type: if lazy { "Uffd" } else { "File" },
                    backend_path: memory,
                },
                enable_diff_snapshots: true,
                resume_vm: false,
            },
        )
        .await
    }
    pub fn jail_root(
        base: &Path,
        executable: &Path,
        id: dabblebox_core::SandboxId,
    ) -> Result<PathBuf> {
        let name = executable.file_name().ok_or_else(|| {
            RuntimeError::Configuration("Firecracker executable name is missing".into())
        })?;
        Ok(base.join(name).join(id.to_string()).join("root"))
    }
}
