# Architecture and the supplied designs

The unit of isolation is a Firecracker process running one guest Linux kernel. The host agent owns its resources for the VM’s entire lifetime. The control plane chooses a host and records the assignment before asking that host to start work. The guest agent owns command processes and service lifecycle inside the VM.

The eight supplied diagrams describe mechanisms rather than a user interface. The following mappings preserve those mechanisms while distinguishing the reference system’s measurements from this implementation.

| Supplied design | dabbleBox implementation | Evidence or difference |
| --- | --- | --- |
| Containers / microVMs / full VMs | Firecracker plus a guest kernel, wrapped by the jailer | No container runtime substitutes for a microVM |
| Nested isolation walls | `runtime/linux/vm.rs`, `guest/workloads.rs`, `runtime/linux/proxy.rs` | Kernel/hypervisor isolation still needs hardware and adversarial validation |
| Four image layers | `tools/build-image.py`, `runtime/linux/layers.rs`, `guest/init.rs` | Exactly four EROFS layers; identical tenant-scoped content shares one host file |
| L0–L6 byte hierarchy | `storage/resolver.rs`, `storage/cache.rs`, Linux memory/disk adapters | Sizes are configurable; reference cache sizes and latencies are not defaults or measured claims |
| Two-phase snapshot publication | `runtime/linux/vm.rs`, `storage/repository.rs` | Full memory capture is synchronous; Firecracker differential snapshots remain an upstream preview feature |
| Fork identity barrier | `core/state.rs`, `guest/server.rs`, `guest/services.rs` | Kernel RNG is forcibly reseeded; arbitrary application RNG/socket state needs a declared service contract |
| Locality-aware placement | `core/placement.rs`, `control/database.rs` | Busy cost currently uses allocated vCPUs, rather than a learned predictor |
| Golden snapshot and many hosts | Host registration, persistent reservations, CLI fan-out, peer reads | Cross-host scale, recovery and burst timings require a real fleet experiment |

## Where a sandbox gets bytes

```mermaid
flowchart TB
  L0[L0: sandbox memory\nprivate changes after first write] --> L1[L1: host file/page cache\nshared immutable backing pages]
  L1 --> L2[L2: verified chunk cache in RAM]
  L2 --> L3[L3: encrypted chunks on local SSD]
  L3 --> L4[L4: configured peer hosts\ncached chunks only]
  L4 --> L5[L5: optional S3 Express]
  L5 --> L6[L6: durable object store]
  L6 -. authenticate, then cache .-> L3
  L4 -. authenticate, then cache .-> L2
```

A cache miss means the next tier is consulted. An authentication error, failed dependency or corrupt object is an error; it is not silently treated as a miss. Peer handlers serve only locally cached bytes, so two peers cannot recursively request the same missing object from each other. Configuring a broken peer can therefore make a read fail even if the durable store has the data. Remove the failed peer explicitly or repair it.

Chunks have a maximum plaintext size of 4 MiB. A content identifier uses a tenant-derived HMAC key, so identical bytes in separate tenants have different identifiers. The engine compresses each chunk with zstd and encrypts it with AES-GCM-SIV using content-derived key material. Authentication and plaintext length checks occur before bytes enter a trusted memory cache or guest read.

The immutable-file adapter uses FUSE with the kernel page cache. It must return the complete requested range or an I/O error; an absent chunk cannot be represented by a sparse hole. Four EROFS images are mapped read-only through Firecracker’s virtio-pmem devices, allowing DAX reads to use host-backed pages. Cold guest RAM is supplied separately through userfaultfd. `UFFDIO_COPY` creates private guest pages; it does not promise cross-VM sharing of those copied RAM pages. Warm restores use a shared memory file with private mappings instead.

## Images and writable state

```mermaid
flowchart TB
  A[Task image A: changes A] --> Repo[Repository layer]
  B[Task image B: changes B] --> Repo
  Repo --> Tools[Tools and runtimes]
  Tools --> Base[Base OS and guest agent]
  Base --> Shared[Host catalog: one file per distinct tenant-scoped artifact]
  Shared --> Guest[Guest: changes / repository / tools / base\nread-only lower layers]
  Private[Private ext4 disk\nOverlayFS upper and work directories] --> Guest
```

Copy-on-write means a child initially references existing immutable data; only a write needs private storage. For a warm disk this uses filesystem reflinks. For a cold disk the ublk adapter keeps a private sparse file and a bitmap recording which 4 KiB blocks were actually written. The bitmap is essential: a deliberately written zero page is different from a page that has never been loaded.

Image assembly records installed package versions. EROFS packing fixes timestamps, UUIDs and block size and disables inline file data for DAX. Repacking identical input trees with the same erofs-utils version is the reproducibility claim. Ubuntu repositories can change over time; the bootstrap package download is not a fully pinned distribution build.

## Placement and ownership

For each compatible host, the scheduler estimates:

$$\text{estimated start milliseconds} = \frac{\text{missing bytes} \times 1000}{\text{estimated fetch bytes per second}} + \text{busy penalty milliseconds}$$

The missing bytes estimate comes from a bounded Bloom filter of cached chunk identifiers. A Bloom filter can falsely say that a chunk is present. That affects the estimate, but the storage reader still verifies and fetches the actual chunk. A host with cached data wins until its occupancy penalty exceeds another host’s transfer cost.

The control database uses SQLite WAL and `BEGIN IMMEDIATE` for reservation updates. A reservation is written before the host RPC, and retries with the same sandbox identity must match the original request. The host separately reserves capacity and a dedicated UID before launching the VM. Unknown outcomes retain their reservation. Reconciliation releases capacity only after the host reports confirmed cleanup.

Host heartbeats include a persistent boot generation, a per-process nonce, an increasing sequence and all unreleased allocations. A host-root file lock prevents two local daemons from owning the same root. Older generations cannot overwrite newer inventory. Losing the root or restoring an old root backup requires deliberate host re-enrollment with a new host ID; silently resetting its generation would violate fencing.

The control service is one active writer service with a local SQLite database. This is a multi-host execution platform, not a consensus-based highly available control plane. Do not run independent controllers against replicas of its database. A production HA design needs a separately reviewed storage/lease contract.

## Resource and lifecycle boundaries

Requests have connection, header, body, concurrency and deadline limits. VM actors have bounded mailboxes. Storage work is bounded by fetch and CPU-worker permits; caches have capacity limits. Commands have output, duration, process-count and history limits. Snapshot jobs reserve a conservative local byte budget before capture; terminal jobs and captured files remain for operator inspection within configured count/byte limits. Automatic object-store garbage collection is not implemented.

The guest gate closes before quiescence. The host proxy gate closes at the same boundary. Each restore installs a new identity and fresh kernel entropy, corrects time, performs service lifecycle work, and then opens admission. A lifecycle failure makes the VM unusable and triggers cleanup; it does not run uncertain state.

See [snapshots](snapshots.md) for consistency, [security](security.md) for the trust model, and [validation](validation.md) for release gates.
