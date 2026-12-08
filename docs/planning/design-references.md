# Supplied architecture design references

Planning session: December 7–8, 2026. Public archive created December 8, 2026.

The eight original screenshots supplied for this project are included below. They come from Core Automation’s [Some Assembly Required](https://www.coreauto.com/some-assembly-required); see the [reference-image notice](assets/NOTICE.md). Their pictured performance, fleet counts and cache capacities belong to that source. dabbleBox’s own measurements are in [the baseline report](../results/2026-12-08/README.md).

These eight diagrams supplied by Derek define the architecture to reproduce in dabbleBox. Their mechanisms are requirements; the pictured timings and fleet counts remain the source’s measurements until dabbleBox reproduces them under documented conditions.

## Required behavior

| Diagram | dabbleBox requirement |
| --- | --- |
| Cache hierarchy | Preserve L0 through L6, nearest-first lookup, optional S3 Express, verification before use, and retention in the host’s SSD and memory caches. The pictured 8 GiB and 2 TiB capacities form the reference deployment profile. |
| Layered images | Build four deterministic immutable layers, reuse identical host files and cached pages, mount them through the EROFS/DAX path, and give each VM private writable scratch storage. |
| Placement | Estimate missing-byte transfer time plus a host-load penalty and prefer the lowest-cost eligible host. Measure warm and cold placement separately. |
| Restore identity | Block work until a fresh hostname, machine ID, kernel randomness, and current time have been installed after every restore. Also gate existing workload execution under a defined service contract. |
| Snapshot publication | Complete disk work, pause, capture matching memory/devices/disk, resume, upload verified 4 MiB chunks, then publish the manifest and READY marker in that order. |
| Isolation | Use one Firecracker VM and guest kernel per sandbox, restricted VMM processes, resource limits, no guest NIC, private host–guest communication, and explicitly granted proxy access. |
| Virtualization model | Build on Firecracker microVMs with a separate guest kernel for each sandbox. |
| Whole platform | Connect image preparation, golden snapshots, durable S3 chunks, host agents, peer caching, and placement into one distributed sandbox system. |

## Supplied diagrams

### Cache hierarchy

![Cache hierarchy](assets/01-cache-hierarchy.png)

### Layered images and shared pages

![Layered images and shared pages](assets/02-layered-images.png)

### Placement based on cached data and load

![Placement based on cached data and load](assets/03-placement.png)

### Restore identity gate

![Restore identity gate](assets/04-fork-identity.png)

### Snapshot capture and publication

![Snapshot capture and publication](assets/05-snapshot-publication.png)

### Isolation and host lifecycle

![Isolation and host lifecycle](assets/06-isolation.png)

### MicroVM virtualization model

![MicroVM virtualization model](assets/07-virtualization-choice.png)

### Whole platform architecture

![Whole platform architecture](assets/08-fleet-overview.png)

