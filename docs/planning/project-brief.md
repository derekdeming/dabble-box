# dabbleBox project brief

Planning session: December 7–8, 2026. Public archive created December 8, 2026.

> This preserves the original project scope and open questions. The user subsequently authorized implementation without waiting for cloud-account verification. A working implementation and [real Linux baseline](../results/2026-12-08/README.md) now exist; [the implementation plan](implementation-plan.md) records the current status. Historical statements about missing host access describe the planning stage, not the completed CI experiment.

Build dabbleBox, a self-hosted sandbox platform on Firecracker that faithfully reproduces the architecture described in Core Automation’s *Some Assembly Required*. The fleet operator runs the platform for their own workloads, and others can deploy the public repository on their own infrastructure.

## In scope

- Deliver a self-hosted platform for the operator’s agents, RL jobs, and evaluations. The first release does not include a hosted service for separate customers.

- Use Firecracker as the virtualization foundation.

- Isolate each sandbox in a Firecracker VM with a restricted host process and explicit resource limits. A host agent owns sandbox lifecycle.

- Provide commands, files, and lifecycle operations over a private host–guest channel. Follow the blog’s guest-without-a-network-card design and explicitly granted, deny-by-default proxy access.

- Capture consistent memory, device, and disk state; fork with private changes; and gate every restored guest until identity, kernel randomness, and time are refreshed. Running-service restore behavior remains to be specified.

- Store snapshots in verified 4 MiB chunks with tenant-scoped content identity, compression, and encryption. Publish the manifest after its data, and READY last.

- Restore missing memory and disk data on demand using userfaultfd and ublk. Use the blog’s cache hierarchy and placement based on cached data and host load; preserve S3 Express as optional.

- Support the blog’s default ext4 images and optional deterministic, uncompressed EROFS layers with overlayfs and private scratch storage. Define the safe hydration and physical-page sharing contracts for DAX.

- Establish correctness and performance with reproducible measurements. The blog’s reported latency and fleet size are reference results; dabbleBox targets remain open.

- Name the product **dabbleBox**.

- Create the local project in a `dabblebox` directory and a public GitHub repository named `dabble-box` during implementation.

- Reproduce the architectural mechanisms in the supplied article and all eight screenshots. Use the USENIX paper and ComputeSDK benchmark to inform implementation and measurement; distinguish source measurements from dabbleBox results.

- Prefer Derek’s existing Linux hosts for runtime validation. Read-only discovery has not yet verified a usable host; an accessible host connection remains required.

## Open questions

- Which free-credit-backed host can run the required Linux/KVM stack? Free credits across providers were considered, but no new award or usable credited host was confirmed during planning. Provider credit does not establish KVM availability. The public funding conclusions are retained in [the funding plan](funding-plan.md).

- Which workload, concurrency, latency, and correctness results will establish successful replication?

- What contract should running services follow before snapshot and after fork, so copied userspace randomness, credentials, and external connections remain safe?

- May mutually distrustful workloads share physical image pages, or should sharing be limited to an explicit trust boundary?

- How should partially cached EROFS layers be exposed through pmem/DAX without returning missing data as valid zero bytes?

## Existing Linux host discovery

No usable Linux execution host was verified during the initial discovery on December 7, 2026. Historical cloud definitions included n1-standard-2 nodes and 100 GB pd-standard disks; these were configuration defaults, not observed machines. Live host access remained unverified. Account identities, project identifiers and account-access details are omitted from this public copy.

The local computer is an Apple M2 Pro MacBook Pro with 16 GB memory. A working host access path is required before CPU, RAM, kernel, filesystem, KVM, and cache-capacity validation can be completed. Architectural planning continues with this prerequisite explicit.

## Validation approach to consider

Begin on one Linux host with KVM access to validate VM isolation, command execution, snapshot consistency, and local forks. Add a second matching host to validate restore with an empty cache, peer chunk transfer, and placement based on cached data and host load. Host specifications and capacity targets remain open.

Firecracker recommends bare-metal hosts for production and cautions that nested virtualization is not sufficiently tested. macOS can support development and portable tests; execution evidence for this design requires Linux/KVM. See [Firecracker production host guidance](https://github.com/firecracker-microvm/firecracker/blob/main/docs/prod-host-setup.md#nested-virtualization).

## References

- [Core Automation — Some Assembly Required](https://www.coreauto.com/some-assembly-required)

- [Author’s X post](https://x.com/skcd42/status/2130057401797935314)

- [USENIX ATC 2023 — Brooker presentation](https://www.usenix.org/conference/atc23/presentation/brooker)

- [ComputeSDK — Burst time to interactive](https://www.computesdk.com/benchmarks/sandboxes/burst-tti)

[Architecture research](research-notes.md)

[Supplied architecture diagrams](design-references.md)

[Read-only host inventory](host-inventory.md)

[Public cloud-credit conclusions](funding-plan.md)

