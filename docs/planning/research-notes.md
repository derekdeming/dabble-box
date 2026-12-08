# Architecture research and unresolved contracts

Planning session: December 7–8, 2026. Public archive created December 8, 2026.

> These are the research notes that informed the implementation. Candidate mechanisms and proposed experiments remain phrased as proposals to preserve that history. For what is now implemented and measured, use [the current architecture](../architecture.md), [implementation plan](implementation-plan.md) and [validated baseline](../results/2026-12-08/README.md). The private host-inventory link has been replaced by its public technical summary.

This research maps the supplied Core Automation article and diagrams to the mechanisms dabbleBox must reproduce and the contracts they leave open. The selected operating model is self-hosted. Derek prefers existing Linux hosts; current discovery has not verified an accessible execution host.

## Architecture described in the article

The source for this inventory is the complete article pasted into the chat, corresponding to [Some Assembly Required](https://www.coreauto.com/some-assembly-required). Direct web retrieval of the blog and X post failed; the paper, benchmark methodology, and upstream documentation were accessible.

| Area | Behavior to reproduce |
| --- | --- |
| Isolation and lifecycle | Give each sandbox its own Firecracker VM and Linux kernel. Restrict the VMM with its own host user, directory, and resource limits. A host agent starts, observes, and stops sandboxes. |
| Guest access and egress | Provide commands, file access, and lifecycle control over a private host–guest channel. Omit a guest network card. Permit internet access only when granted, through a host proxy that denies access by default. |
| Golden snapshots | Prepare the operating system, tools, task files, and warm services once, then capture a reusable machine state. |
| Consistent capture | Complete pending disk work, pause the guest, capture memory and device state, clone the disk using shared filesystem blocks, and resume. Upload proceeds after the parent resumes. |
| Publication | Divide artifacts into 4 MiB chunks; name them using tenant-keyed content hashes, compress and encrypt them, upload and verify them, publish the manifest, and write READY last. Restore only published snapshots. |
| Local forks | Map an immutable saved memory file privately for each child and clone its disk with copy-on-write. Each child owns its subsequent changes. |
| Cold restore | Prefetch a limited working set, then use userfaultfd for guest-memory faults and ublk for disk reads to retrieve missing chunks on demand. |
| Restore gate | Block new work until the guest receives a new hostname and machine ID, 32 bytes of fresh kernel randomness, and current time. Apply the gate after every restore. |
| Placement | Filter eligible hosts, then compare estimated missing-data fetch time plus a load penalty. The article describes the scoring rule; compatibility filtering is a required integration detail from Firecracker. |
| Default image format | Use an ext4 image with a private copy-on-write clone per sandbox. |
| Optional layered images | Build four deterministic, uncompressed EROFS layers: base OS and agent; tools and runtimes; earlier repository state; latest repository changes. Stack them with overlayfs and direct writes to private scratch storage. |
| Shared image pages | Expose immutable layers through memory-like devices and DAX so guests can read shared host pages without keeping separate guest page-cache copies. The sharing boundary remains a design decision. |

## Cache lookup

The article describes seven levels: guest memory; shared host memory; an in-memory chunk cache; local SSD; neighboring hosts; optional S3 Express; and durable S3 Standard. Retrieved chunks are verified before use and retained in local caches. Missing or corrupt content must never become fabricated bytes.

The reported 8 GiB memory cache and 2 TiB SSD cache describe the authors’ deployment. dabbleBox’s cache sizes must follow measured working sets and the available hosts.

## Upstream support and limits

Firecracker provides snapshots, userfaultfd integration, vsock, and virtio-pmem. Its Nitro Sandbox path does not support snapshots or pmem, so this architecture uses Linux/KVM. vsock is a proposed transport: the blog does not specify its full private-channel protocol. See [snapshot support](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/snapshot-support.md) and [pmem](https://github.com/firecracker-microvm/firecracker/blob/main/docs/pmem.md).

Firecracker leaves disk snapshot management to its integrator. Memory backing data must stay immutable while used; established vsock connections reset on restore; hardware and software compatibility restrict which host can load a snapshot. Full memory capture is synchronous, so a fast disk reflink does not make the entire snapshot pause a metadata-only operation. Differential snapshots are documented as developer preview. See [snapshot support](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/snapshot-support.md).

userfaultfd supplies an integration point for a supervised memory pager. The upstream example copies pages into guest RAM and does not by itself establish shared physical pages for every cold-restored VM. dabbleBox must define page ownership, cancellation, resource limits, and failure behavior. See [Firecracker UFFD integration](https://github.com/firecracker-microvm/firecracker/blob/v1.18.0/docs/snapshotting/handling-page-faults-on-snapshot-resume.md).

Linux supports DAX for uncompressed EROFS data and overlayfs for private writes. DAX is not exclusive to EROFS; ext4 also supports it. EROFS’s relevant property here is the immutable image layout. See [EROFS](https://docs.kernel.org/filesystems/erofs.html) and [Linux DAX](https://docs.kernel.org/filesystems/dax.html).

## Contracts to resolve

- **Running services after a fork.** Reseeding the kernel does not reset application random generators, cached credentials, service identities, or external effects. Blocking new commands also does not stop existing processes from running. Define workload quiescence and restore hooks before supporting arbitrary live-service forks. [Firecracker clone entropy guidance](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/random-for-clones.md)

- **Cold EROFS layers.** pmem maps a host file separately from guest RAM. Define how unavailable file ranges wait for verified data. A sparse hole cannot represent a missing chunk if the guest can read it as valid zeros. This needs an early Linux feasibility experiment.

- **Physical-page sharing.** Upstream warns that sharing a pmem backing file between VMs can expose side channels. Define which workloads may share pages, even within a self-hosted deployment. [pmem security guidance](https://github.com/firecracker-microvm/firecracker/blob/main/docs/pmem.md#security)

- **Snapshot consistency.** Specify the exact guest flush, quiescence, pause, memory/device capture, disk clone, and resume sequence, including failure handling. Filesystem consistency does not establish application consistency for an active database.

- **Publication and retention.** Specify immutable identifiers, authenticated and versioned manifests, retries, concurrent publishers, READY visibility, data pinning, retention, and garbage collection.

- **Encryption and identity.** Choose a reviewed key derivation and authenticated-encryption design. The article does not disclose algorithms or key rotation. The USENIX design has its own encryption and salt scheme and avoids compression, so it is precedent rather than a ready-made matching protocol. [USENIX paper](https://www.usenix.org/system/files/atc23-brooker.pdf)

- **Failure and resource ownership.** Define command deadlines, cancellation, bounded output and transfers, expiration, idempotency, host-agent restart behavior, orphan cleanup, and failed-pager handling. Account for caches and helper processes as well as VMs.

- **Proxy behavior.** Specify how tools without a guest NIC reach the host proxy and whether the supported traffic includes HTTP(S), arbitrary TCP, or a narrower set.

## Proposed resolution of the missing details

**Demand-loaded EROFS files.** Test a read-only FUSE filesystem in cached mode as the host view of each immutable layer. Firecracker’s pmem maps the file with shared host pages; a missing page would wait for the filesystem to fetch and verify its backing chunk. Use a stable inode, fixed length, and authenticated manifest. Never represent absent content as a sparse hole or short successful read. This is a candidate composition to prove on Linux, not a claim about the blog’s implementation. See [Firecracker pmem implementation](https://github.com/firecracker-microvm/firecracker/blob/v1.18.0/src/vmm/src/devices/virtio/pmem/device.rs), [FUSE mmap behavior](https://docs.kernel.org/filesystems/fuse/fuse-io.html), and [FUSE read contract](https://github.com/libfuse/libfuse/blob/master/include/fuse_lowlevel.h).

The first experiment should map a small known EROFS layer into two VMs, delay a missing chunk, verify exact bytes after it arrives, reject corrupted data, measure actual page sharing, prove private overlay writes, and exercise bounded teardown when the serving process stalls or exits. Fully materialized layers are a useful comparison, but would not establish first-touch layer loading and must not become an automatic fallback.

**Warm-service restoration.** Combine a host admission gate with a guest workload gate. Freeze the workload subtree while leaving the management agent runnable, and wait for the kernel to acknowledge freezing before capture. A restored child stays blocked until its identity, entropy, clock, and required service state are ready. See [cgroup freezer semantics](https://docs.kernel.org/admin-guide/cgroup-v2.html).

A service with cached unique state or external dependencies needs a cooperative before-snapshot safe point and after-restore hook. Its business threads must remain parked while the restore hook repairs state; unfreezing and then invoking an ordinary script is racy. Hookless services need an audited clone-safe contract. The experiment should prove that background work cannot run before release, stale acknowledgments cannot open a new generation, failed hooks keep admission closed, and the original VM resumes correctly. See [clone entropy guidance](https://github.com/firecracker-microvm/firecracker/blob/main/docs/snapshotting/random-for-clones.md) and [runtime-hook ownership](https://docs.aws.amazon.com/lambda/latest/dg/snapstart-runtime-hooks.html).

## Existing-host validation

Derek selected existing Linux hosts and asked Codex to discover them. Read-only local, cloud CLI, Kubernetes, and browser checks found historical GKE configuration but no verified usable Linux host. See the [host inventory](host-inventory.md) for confirmed observations and access limits.

The proposed sequence is one host for boot, execution, snapshot, local fork, isolation, and teardown; then two matching hosts for cold restore, peer caching, object-store reads, and placement. A third host would improve failure and load tests, but is not required to begin. These are proposed test stages, not a claim about available capacity.

Check KVM access, cgroups, userfaultfd access, ublk/io_uring support, and a host filesystem that can reflink disk files. Build guest kernels with the required vsock, EROFS, overlayfs, and pmem/DAX features. Bare metal is Firecracker’s production recommendation. Pin and test the combined runtime and kernel configuration; do not infer compatibility from individual features. See [host guidance](https://github.com/firecracker-microvm/firecracker/blob/main/docs/prod-host-setup.md#nested-virtualization), [kernel policy](https://github.com/firecracker-microvm/firecracker/blob/v1.18.0/docs/kernel-policy.md), and [ublk](https://docs.kernel.org/block/ublk.html).

## Benchmark evidence

The article reports a 24 ms median in a 100-sandbox burst, 29 ms versus 293 ms medians in a separate local/cold placement experiment, 32 forks in under 200 ms, and a fleet peak of 108,000 sandboxes. Its discussion of more than 200,000 concurrent sandboxes is a design aspiration. These are separate author-reported results, not dabbleBox acceptance guarantees.

ComputeSDK defines burst time to interactive as 100 concurrent creations through the first successful command. The inspected harness runs `node -v`, requires a zero exit code, excludes teardown, and defaults to two iterations with concurrency one. Reproducing a burst therefore requires explicit settings and a pinned harness. See [methodology](https://www.computesdk.com/benchmarks/sandboxes/burst-tti) and [harness at c211311](https://github.com/computesdk/benchmarks/blob/c211311c311cd7ad3f84d38e78b043ac3280d7fe/benchmarks/sandbox/tti.bench.ts).

Proposed measurements include snapshot consistency and private writes, interruption during publication, byte-for-byte cold-restore checks, peer loss and corruption, deterministic layer reuse, physical-memory savings, and placement accuracy. Performance reports should include raw observations, success rate, p50/p95/p99, cache state, client location, guest resources, and host configuration. Capacity claims follow sustained-load evidence.

