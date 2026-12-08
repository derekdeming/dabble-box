# Run dabbleBox on Linux

The first installation is a dedicated single-host validation environment. It uses local durable storage, loopback APIs and root-owned configuration. It provisions no cloud resources and does not format an existing disk. The same binaries support remote hosts and S3, but multi-host performance and failure behavior require their own validation.

## Requirements

Use native x86-64 or aarch64 Linux with hardware virtualization exposed through `/dev/kvm`. Nested virtualization must actually expose KVM; a cloud VM's CPU count alone does not establish compatibility. The host also needs `/dev/userfaultfd`, `/dev/ublk-control`, `/dev/fuse`, cgroup v2, and enough unused UID space for the configured dedicated range.

Put the entire host state root on a filesystem that supports `FICLONE`. XFS with reflinks and a 4 KiB block size is the intended first validation target. The root must be an absolute canonical path, owned by the daemon and mode `0700`. Do not use a home directory, `/`, a symlink, or an existing shared directory. Keep the root path short enough for Linux Unix-domain socket path limits; `/var/lib/dabblebox` fits the default layout.

Reserve memory for the host agent, control service, caches, kernel, FUSE, filesystem page cache and VMM overhead before setting guest capacity. The example uses a 256 MiB chunk cache in each service, an 8 GiB encrypted disk cache and a 64 GiB conservative snapshot admission budget. These are tunable limits, not a sizing recommendation for every machine. Reflinks initially share blocks, but independent writes can eventually consume each sandbox's full disk allocation.

On Ubuntu 24.04, install native build dependencies:

```sh
sudo apt-get update
sudo apt-get install -y build-essential clang libclang-dev pkg-config libudev-dev \
  bc bison flex libssl-dev libelf-dev debootstrap erofs-utils e2fsprogs \
  xfsprogs curl ripgrep python3
sudo modprobe fuse
sudo modprobe ublk_drv
```

Load the appropriate KVM module if the host does not already expose `/dev/kvm`. A missing kernel feature must be enabled in the host kernel; the software does not emulate it or switch isolation mechanisms.

## Build binaries, kernel and images

Use the pinned Rust toolchain. Every build is native and runs without Docker.

```sh
cargo build --release --locked -p dabblebox-host -p dabblebox-control \
  -p dabblebox-guest -p dabblebox-cli
tools/install-firecracker.sh .local/firecracker
tools/build-kernel.sh .local/kernel
```

The download scripts pin Firecracker/jailer 1.18.0 and Linux 6.18.67 by SHA-256. The kernel starts from the pinned Firecracker configuration and explicitly requires EROFS, DAX, virtio-pmem, vsock, cgroups and OverlayFS. Kernel builds use eight jobs. Updating the VMM, guest kernel or exposed CPU contract creates a new snapshot compatibility group; rebuild golden snapshots accordingly.

Prepare trusted repository and change trees. An empty changes directory is valid. The builder includes basic Python, Node, Git and curl packages in the tools layer by default.

```sh
mkdir -p .local/example-repository .local/example-changes
printf 'print("hello from dabbleBox")\n' > .local/example-repository/hello.py
sudo tools/build-image.py --output .local/image \
  --guest-binary target/release/dabblebox-guest \
  --guest-config examples/guest.toml \
  --repository .local/example-repository --changes .local/example-changes
```

The output contains `image.json`, `root.ext4`, four EROFS images and `build.json` with package versions and hashes. `trees/` and `tool-root/` are build inputs/intermediates; do not install those on an execution host. The repository/change inputs are trusted image-building inputs, not downloaded and executed inside the privileged host agent.

## Create a private configuration

First prepare `/var/lib/dabblebox` on the chosen reflink filesystem with mode `0700`. The configuration generator probes the kernel and CPU, produces independent random API/peer/registration tokens and a storage root key, and refuses to overwrite its output directory.

For example, **after reserving host overhead**, a small test host might allocate four vCPUs, 1 GiB of guest memory and 16 GiB of logical guest scratch:

```sh
sudo tools/configure-local.py --output /etc/dabblebox \
  --state-root /var/lib/dabblebox --binaries "$PWD/target/release" \
  --firecracker-directory "$PWD/.local/firecracker" \
  --kernel "$PWD/.local/kernel/vmlinux" \
  --vcpus 4 --memory-mib 1024 --scratch-gib 16
sudo mkdir -p /var/lib/dabblebox/images/default
sudo cp --sparse=always .local/image/{base,tools,repository,changes}.erofs \
  .local/image/root.ext4 .local/image/image.json .local/image/build.json /var/lib/dabblebox/images/default/
sudo install -m755 target/release/dabblebox-host target/release/dabblebox-control \
  target/release/dabblebox /usr/local/bin/
```

The generated `seed.json` specifies a 1-vCPU, 256-MiB guest and a 4-GiB private disk. Match its scratch allocation to `--disk-mib` if the image size changes. The Firecracker and kernel paths in the generated host config must remain available; place them under an administrator-owned installation directory for a lasting service installation.

Install the systemd units on a distribution supporting `DelegateSubgroup` (Ubuntu 24.04 does). The host service delegates CPU, memory and process controllers, moves the agent into its own subgroup and lets the jailer create VM subgroups under `vms`.

```sh
sudo install -m644 deploy/dabblebox-host.service deploy/dabblebox-control.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl start dabblebox-control dabblebox-host
sudo journalctl -u dabblebox-host -u dabblebox-control -f
```

The example units and local config share root-owned state. For separated machines, give the control service its own unprivileged user and state/credential paths. `ProtectSystem`/`ReadWritePaths` in the control unit must match those paths. The host agent still requires privileges for jailer, mounts, device operations and cgroups.

Seed a golden snapshot, then use the control-plane client config:

```sh
sudo dabblebox --config /etc/dabblebox/client-host.toml seed --request /etc/dabblebox/seed.json
sudo dabblebox --config /etc/dabblebox/client-control.toml create \
  --tenant default --snapshot GOLDEN_SNAPSHOT_UUID
sudo dabblebox --config /etc/dabblebox/client-control.toml exec SANDBOX_UUID -- \
  python3 /workspace/hello.py
```

Commands print identities before mutations, so an interrupted client has an identity to inspect. Execution output is JSON with base64 stdout/stderr. See [API and CLI](api.md) for examples and retry behavior.

## More than one host

Configure a shared durable backend in both control and host configs:

```toml
[storage.durable]
kind = "s3"
bucket = "YOUR_EXISTING_BUCKET"
region = "YOUR_REGION"
express = false
```

Use the object store client's supported AWS credential chain; never place access secrets in committed config. The root storage key must match across services serving the same installation. Peer credentials must match the receiving host's peer token. Give each host its own ID, private root, cache directory and dedicated UID range. Use HTTPS for advertised URLs and registration endpoints; supply a certificate and key through `[tls]` and configure client trust through the system trust store.

Optional `[[storage.peers]]` entries name explicit peer origins and token files. Optional `[storage.express]` uses `kind = "s3"`, the directory bucket's name/region and `express = true`. S3 Express is a cache tier; the durable backend remains authoritative. Configuring these services can incur provider charges. The repository neither creates accounts nor spends cloud credits.

The single active control service uses local SQLite WAL. Back up its database consistently and preserve host identities and boot generations. Do not independently restore an old host generation file while retaining its existing control-plane host identity.

## Retention and failures

Records, snapshot jobs and retained captures have configured admission bounds. Reaching a bound rejects new work visibly. Automatic historical-record pruning and remote-object garbage collection are not implemented; define an explicit retention procedure before sustained use. Never delete chunks merely because one snapshot was removed: other manifests can reference the same tenant-scoped chunks.

A host restart stops uncertain VMs and reconciles their owned resources. A failed cleanup retains capacity. Restart the affected host after correcting device/mount issues; do not erase its journal to make an uncertain VM disappear from accounting. Unpublished captures are not restorable unless an authenticated READY record exists.

Set `RUST_LOG=dabblebox_runtime=debug` on a host to time jail setup, VMM API socket readiness, boot or restore, and guest admission in microseconds. Guest admission uses the remaining startup deadline. The host checks the identity and release acknowledgements before it opens the guest proxy.

For a prepared disposable test host, `tools/runtime-smoke.py` starts both services itself and exercises actual warm/cold restore, private writes and differential publication. Stop installed services first because the local example ports and host root have one owner. See [validation](validation.md).
