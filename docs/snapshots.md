# Snapshot consistency and restore

A snapshot has two different milestones: the source VM has resumed, and the snapshot is durable enough for another host to restore. The API represents capture/publication as a job; READY means the second milestone has completed.

```mermaid
sequenceDiagram
  participant H as Host agent
  participant G as Guest agent
  participant F as Firecracker
  participant S as Durable storage
  H->>H: Close outbound proxy gate
  H->>G: Quiesce with a unique operation ID
  G->>G: Close command gate, prepare services, freeze workloads, syncfs
  G-->>H: Quiescence acknowledged
  H->>F: Pause virtual CPUs
  H->>F: Save memory and device state
  H->>H: Reflink private disk / freeze disk overlay
  H->>F: Resume virtual CPUs
  H->>G: Continue original operation
  G->>G: Thaw, resume services, reopen command gate
  H->>H: Reopen proxy gate
  H->>S: Compress, encrypt, upload and verify chunks
  H->>S: Upload authenticated manifest
  H->>S: Write authenticated READY last
```

The immutable capture is moved outside the VM’s jail before publication work uses it. The VM can keep writing its live disk because the captured reflink or overlay view retains the earlier blocks. Firecracker’s memory dump itself happens while paused; this implementation does not claim constant pause time independent of guest memory size.

Publication verifies every distinct referenced chunk in the durable store. The manifest records exact artifact lengths, chunk coverage, tenant, snapshot identity, parent, kernel hash, CPU fingerprint, Firecracker version, guest protocol, VM size and ordered image layers. READY authenticates the manifest identity. Readers never restore from the presence of a manifest alone.

Failure before READY leaves unpublished data. A completed READY record cannot be overwritten with different contents. A failed publication invalidates the running VM’s differential-memory base; a subsequent full capture is required. This prevents a later delta from being incorrectly composed with a base older than Firecracker’s dirty-page reset.

## Differential state

Firecracker emits a sparse memory diff. Sparse extents identify changed pages, including pages intentionally written as zero. The publisher overlays only those extents onto the previous memory artifact, producing a complete manifest. Unchanged chunks are referenced again. The private disk overlay uses its explicit dirty bitmap for the same reason.

The manifest is self-contained: a restore does not need to replay an unbounded parent chain. `parent` records lineage, while memory and disk each list their complete resolved contents. Differential snapshots inherit the upstream feature’s preview status until the real-kernel suite establishes correctness for the pinned release and host configuration.

## Restore gate

```mermaid
flowchart LR
  Snapshot[Captured guest\ncommand gate closed] --> A[Child A: new VM]
  Snapshot --> B[Child B: new VM]
  A --> IA[New machine ID\nfresh kernel RNG seed\ncurrent time]
  B --> IB[Different machine ID\ndifferent seed\ncurrent time]
  IA --> HA[Service restore contract]
  IB --> HB[Service restore contract]
  HA --> RA[Admit work]
  HB --> RB[Admit work]
```

Kernel reseeding uses `RNDADDENTROPY` followed by `RNDRESEEDCRNG`. The second operation forces replacement of an already initialized kernel generator. The task filesystem gets the new machine ID as well as the management filesystem. Existing vsock streams are not reused after restore.

An application can have its own random generator, UUID pool, TLS keys, sockets, leases or buffered writes. Kernel reseeding cannot repair arbitrary application state. A warm service must either be explicitly audited as clone-safe or provide prepare/restore/continue-original hooks. Cooperative services must hold an application-level admission barrier until their restore hook finishes; thawing a process alone cannot prevent it from consuming inherited private state.

## Recovery semantics

- Host records are written atomically and fsynced before launching a VM. A restarted host discards uncertain owned VMs and records terminal failure after cleanup.
- Snapshot jobs survive restart. An interrupted job is reconciled against authenticated durable READY. A dependency or authentication failure prevents that reconciliation from pretending the snapshot is missing.
- Retained warm disk references are an in-process cache. After a host restart, restore uses the cold path. Durable snapshots remain available.
- A timed-out create can be inspected or repeated with the same identity and identical body. A timed-out command must not be blindly retried: execution may have occurred.
- Snapshot local bytes are bounded by configured admission budgets. There is no automatic deletion of historical snapshots, orphaned remote chunks or records. Operators must plan retention before sustained production use.
