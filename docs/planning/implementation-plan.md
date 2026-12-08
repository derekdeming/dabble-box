# Implementation plan and remaining work

This roadmap reconciles the original [project brief](project-brief.md), [research](research-notes.md) and [eight design references](design-references.md) against implementation/documentation commit `91c8ad5`. It is a status map created for the repository export, not a claim that every research proposal was already resolved when the original Pages were written.

The first release remains a self-hosted platform operated for its own agents, RL jobs and evaluations. A separately hosted customer service is outside that agreed first-release scope.

## Milestones and evidence

| Workstream | Current state | Evidence and remaining limit |
| --- | --- | --- |
| Project and module boundaries | Implemented | Public repository, eight Rust crates, versioned contracts and documented ownership; see [workspace](../../README.md#workspace) |
| Artifact identity, encryption and publication | Implemented; focused tests pass | Tenant-scoped chunks, authenticated manifests and READY-last publication; [storage tests](../../crates/storage/tests/integrity.rs). Cryptographic/key-lifecycle review remains a release gate |
| Single-host VM lifecycle | Implemented; real Linux baseline passes | Jailer, resource accounting, guest command/file operations, identity gate, Python/Node and loopback-only networking; [baseline](../results/2026-12-08/README.md) |
| Full/differential snapshots and private writes | Implemented; real Linux baseline passes | Consistent capture, warm children, cold restore through userfaultfd/ublk, and differential write preservation. Hard-crash and disk-pressure fault matrices remain open |
| Four-layer images and host-backed pages | Implemented; functional path validated | Deterministic EROFS packaging, FUSE-backed immutable files, pmem/DAX and private OverlayFS writes. Delayed/corrupt layer-read experiments and physical-sharing measurements remain open |
| Cache hierarchy and locality placement | Implemented; partial validation | Bounded local caches and reservation/placement tests pass. Genuine multi-host peer traffic, remote S3 and optional S3 Express still need integration evidence |
| Warm-service cloning | Contract and hooks implemented | Audited/cooperative service declarations exist. Real stateful-service tests must prove quiescence, userspace uniqueness and admission barriers before broad service support is claimed |
| Operator API, CLI and deployment | Implemented; basic flow validated | Authentication, deadlines, service units, build/configuration tools, CLI file transfers and burst execution; [API](../api.md) and [operations](../operations.md) |
| Performance baseline | One small run recorded | Four concurrent sandboxes completed successfully with raw observations. This establishes a functional baseline, not the blog’s larger-scale latency or density |
| Sustained production operations | Open | Retention/deletion/garbage collection, backup/recovery procedures, resource-pressure testing and independent security review remain work before production use |

## Decisions made after the original planning notes

| Original question | Current decision |
| --- | --- |
| How should the guest communicate without a NIC? | Private vsock framing for commands/files/lifecycle; explicit host proxy for granted outbound destinations |
| How should absent EROFS bytes be represented? | Read-only cached FUSE files with stable artifact identities; complete verified ranges or explicit errors, never sparse holes standing in for unavailable content |
| Which workloads share immutable backing files? | Tenant-scoped artifact identities; the physical-page sharing threat model still requires deployment review |
| How are chunks protected? | Tenant-derived content identity, zstd compression and authenticated AES-GCM-SIV encryption; this is dabbleBox’s chosen protocol, not a claim about undisclosed source-system algorithms |
| How is copied unique state repaired? | Fresh host identity/entropy/time plus a guest admission gate and declared service cloning contract; kernel reseeding does not repair arbitrary userspace state |
| How does scheduling persist ownership? | One active SQLite/WAL control service, durable reservations and host journals, boot-generation fencing and explicit cleanup acknowledgements |
| Which host can begin validation? | An ephemeral standard GitHub Linux runner supplied the first real x86_64 baseline without cloud-account verification |
| Which performance claim is justified now? | The recorded four-sandbox experiment only; broader targets and comparable source-benchmark runs remain to be established |

## Next distributed validation stage

Use two compatible Linux hosts with a shared durable store and controlled HTTPS connectivity. Record their actual hardware and kernel capabilities before enrolling them. The [host plan](host-inventory.md) and [funding plan](funding-plan.md) preserve the constraints for obtaining that capacity.

- Restore a published snapshot on a host whose relevant caches are empty; verify exact memory/disk contents and successful commands.
- Exercise peer hits, peer misses, a lost peer, delayed responses and corrupted bytes. Confirm that failures remain observable and cannot fabricate guest data.
- Verify actual S3 publication/read behavior; test optional S3 Express independently from the durable tier.
- Compare warm-versus-cold placement under controlled occupancy, including Bloom-filter false positives and compatibility rejection.
- Race create retries, host reports and stop/reconciliation. Confirm a sandbox identity never allocates a second VM after an uncertain outcome.

The existing single-host restart test retains the SSD chunk cache. It must not be relabeled as an empty-cache or remote-object-store experiment.

## Correctness and operational fault matrix

| Boundary | Required experiment | Acceptance condition |
| --- | --- | --- |
| Publication | Interrupt chunk upload, manifest publication and READY publication separately | No partially published snapshot is advertised as restorable |
| Device/page serving | Delay, corrupt or remove needed chunks and stop a serving helper | No missing data becomes zero-filled success; work and cleanup remain bounded |
| Snapshot consistency | Exercise writes, flushes, full captures and multiple successive diffs | Restored artifacts match the intended captured state, including deliberate zero writes |
| Host ownership | Hard-stop/restart during create, execution, capture and publication | No duplicate owner or premature capacity release; uncertain resources are visible and reconciled |
| Resource pressure | Exhaust guest memory/process limits and stress scratch/cache capacity | Limits contain the workload and failures preserve host/control-plane operability |
| Service cloning | Fork a real cooperative service with background work, cached unique state and external connections | Work cannot cross the restore gate before repair; failed hooks keep admission closed |
| Isolation and egress | Attempt path escapes, prohibited destinations, DNS rebinding and malformed protocol messages | The declared filesystem/network/control boundaries hold and errors are observable |
| Retention | Define deletion roots, pinning and reclamation under concurrent restores/publication | Referenced data cannot be reclaimed; abandoned data can eventually be recovered safely |

These are pending acceptance experiments, not completed guarantees. The detailed [release gates](../validation.md#before-a-production-release) remain authoritative.

## Performance reproduction plan

Start with repeated warm and cold baselines, then run 32-fork and 100-create experiments only on capacity that can support the requested concurrency. Use the same images, guest resources, workload, client placement and timing boundary for comparisons. Hold the burst allocated until all first-command attempts finish, then clean up.

Record raw samples, failure/cleanup counts, the last sandbox’s interactive time, median/p95/p99 where the sample size supports them, cache state, host occupancy and measured resource use. Separate per-VM RSS from actual shared/private physical memory so shared pages are not counted repeatedly. Measure immutable image sharing and cold-copied guest RAM independently.

The current CLI uses `/bin/true` as its first command. The researched ComputeSDK harness used `node -v`; use a matched workload and a pinned harness before comparing results. The blog’s reported timings, 108,000-sandbox peak and larger design aspiration remain source-system observations or goals, not dabbleBox release guarantees.

No arbitrary latency or fleet-size target is added by this archive. Acceptance targets should follow an explicit workload and available-host profile, with reproducible evidence attached to the relevant release.
