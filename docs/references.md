# Source references

The project reconstructs the published architecture in independent code. It does not claim access to Core Automation’s private source, deployment configuration or benchmark environment.

- [Core Automation: Some Assembly Required](https://www.coreauto.com/some-assembly-required) — architectural mechanisms and the eight supplied design references. Names, diagrams and reported performance belong to the source system; dabbleBox’s implementation/evidence is documented separately.
- [USENIX ATC 2023: On-demand Container Loading in AWS Lambda](https://www.usenix.org/conference/atc23/presentation/brooker) — background for content-addressed, demand-loaded container data and distributed caching.
- [ComputeSDK burst time-to-interactive benchmark](https://www.computesdk.com/benchmarks/sandboxes/burst-tti) — reference timing methodology and public provider comparisons.
- [Firecracker 1.18.0 documentation](https://github.com/firecracker-microvm/firecracker/tree/v1.18.0/docs) — VMM API, jailer, snapshots, vsock and platform requirements.
- [Firecracker virtio-pmem](https://github.com/firecracker-microvm/firecracker/blob/v1.18.0/docs/pmem.md) — DAX guest configuration, read-only mapping behavior and shared-page security considerations.
- [EROFS image tooling](https://erofs.docs.kernel.org/en/latest/mkfs.html) and [mkfs.erofs manual](https://github.com/erofs/erofs-utils/blob/v1.8.10/man/mkfs.erofs.1) — deterministic image parameters and DAX-compatible file layout.
- [Linux releases](https://www.kernel.org/releases.json) and [kernel.org SHA-256 checksums](https://cdn.kernel.org/pub/linux/kernel/v6.x/sha256sums.asc) — the pinned Linux source archive.

The [planning archive](planning/README.md) preserves the project brief and research notes. The eight user-supplied screenshots are included in [the design-reference document](planning/design-references.md) with a [separate reference-image notice](planning/assets/NOTICE.md). The full pasted article remains an external research source rather than a copied repository document. The repository’s Mermaid diagrams describe dabbleBox’s implemented contracts.

This repository’s source is Apache-2.0. Firecracker is Apache-2.0; Linux kernel source/configuration and Ubuntu packages retain their upstream licenses. The build tools download those components explicitly. A distribution containing built guest images or kernels must include the relevant notices and satisfy the upstream distribution obligations.
