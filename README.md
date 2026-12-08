# dabbleBox

A self-hosted Firecracker sandbox platform for running untrusted code in small Linux virtual machines. Build an image once, capture a golden snapshot, then restore independent sandboxes near their cached data.

**Status: implementation preview.** The repository contains the control plane, host daemon, guest agent, storage engine, CLI, image tools, service units, and focused tests. Linux compilation and portable correctness checks are separate from actual microVM execution. Consult [validation](docs/validation.md) before treating an adapter or performance target as proven. This is not yet a production release or an independently audited isolation boundary.

The [first real Linux baseline](docs/results/2026-12-08/README.md) passed warm/cold restores, differential snapshots, Python/Node execution, CLI file transfers and a four-sandbox burst. All four reached their first command within 294 ms in that single colocated run. The linked report includes raw results, hardware and limits; larger-scale blog performance remains to be reproduced.

The architectural reference is [Core Automation’s Some Assembly Required](https://www.coreauto.com/some-assembly-required). dabbleBox is an independent implementation of the published mechanisms; the article does not provide the authors’ complete implementation. The documentation maps each supplied design to the code and states the remaining differences. Published Corebox timings and fleet counts are not dabbleBox results.

## What is implemented

- Firecracker 1.18.0 under its jailer, a private guest kernel, per-VM UIDs and cgroups, and no guest NIC. Commands and files travel over vsock. Optional outbound access passes through an exact-host allowlist proxy.
- Four uncompressed EROFS layers—OS, tools, repository, changes—mounted through read-only virtio-pmem/DAX, with a private writable OverlayFS upper layer.
- Full and differential snapshots. Quiesce the guest, pause virtual CPUs, capture state, reflink the disk, resume, then compress/encrypt/upload. Authenticate a READY marker only after durable chunks and the manifest are complete.
- Warm copy-on-write restores using a shared logical memory file and reflinked disk. Cold restores use userfaultfd for memory and ublk for a private disk overlay; missing or corrupt bytes cause explicit errors.
- Tenant-scoped 4 MiB chunks, authenticated encryption, bounded memory and SSD caches, peer reads, optional S3 Express, and a durable S3 or explicitly configured local-directory backend.
- Persistent placement and capacity reservations. Account for missing bytes and host occupancy, enforce platform compatibility and host leases, and fence stale host generations.
- A restore gate that refreshes machine identity, kernel randomness, and time before admitting work. Warm services must declare an audited or cooperative cloning contract.

```mermaid
flowchart LR
  CLI[CLI / API client] --> Control[Control plane\nSQLite reservation ledger]
  Control --> A[Host agent A]
  Control --> B[Host agent B]
  A --> VMs[Firecracker microVMs\nprivate writable disks]
  B --> More[Firecracker microVMs]
  A <--> B
  A --> Store[Authenticated chunks\nS3 or local directory]
  B --> Store
```

## Start here

The [plans and research archive](docs/planning/README.md) contains the project brief, architecture research, original eight design diagrams, public host/funding notes and current implementation roadmap.

1. Read the [architecture and design mapping](docs/architecture.md).
2. Follow the [Linux setup guide](docs/operations.md). A host needs KVM, userfaultfd, ublk, FUSE, cgroup v2 and a reflink-capable filesystem. The Mac can build the CLI and run portable checks; it cannot execute Firecracker.
3. Use the [API and CLI guide](docs/api.md) to seed, create, execute, snapshot, fork and delete.
4. Review [security and restore semantics](docs/security.md), [snapshot consistency](docs/snapshots.md), and the [validation plan](docs/validation.md).

The local setup creates no cloud resources and requires no cloud billing account. It deliberately configures a local durable directory. A multi-host installation should configure a shared durable object store and HTTPS between services.

## Workspace

| Crate | Responsibility |
| --- | --- |
| `core` | Versioned contracts, identities, resource accounting, placement and restore gates |
| `storage` | Tenant encryption, chunks, caches, manifests and atomic publication |
| `runtime` | Firecracker, Linux filesystem/device adapters and bounded process I/O |
| `guest` | Guest PID 1, execution, files, warm services and proxy ingress |
| `api` | Authentication, HTTP admission, TLS, deadlines and typed client |
| `host` | VM ownership, journal, snapshot jobs, heartbeats and recovery |
| `control` | Persistent reservations, routing, host leases and reconciliation |
| `cli` | The `dabblebox` command and raw burst benchmark reports |

Rust 1.92.0 and dependencies are pinned. Build the portable client with `cargo build --locked -p dabblebox-cli`. Focused validation commands and the exact distinction between tested contracts and hardware behavior are in [validation](docs/validation.md). Do not substitute a successful build for a sandbox isolation or throughput result.

Licensed under Apache-2.0. External components keep their own licenses; see [source references](docs/references.md).
