# Host inventory and validation plan

Public technical edition of the host-discovery notes from December 7–8, 2026, with the subsequent Linux validation result added. Account identities, infrastructure identifiers and private configuration paths are omitted.

## Initial discovery

Read-only discovery did not verify an accessible Linux execution host at the planning stage. Historical Kubernetes/cloud connections and infrastructure definitions were present, but their deployed machines could not be inspected through the available access. This was an access-limited result, not proof that no other machines existed.

| Requested detail | Initial observation | Limit |
| --- | --- | --- |
| Number of hosts | No usable Linux host verified; two historical cluster contexts were present | Saved contexts do not establish live clusters or node counts |
| Bare metal or VM | Historical definitions described cloud VMs managed through GKE | No bare-metal execution host was verified |
| CPU | Saved default was `n1-standard-2`, described in the planning research as an Intel x86 machine type with 2 vCPUs | Configuration default, not a live CPU observation |
| RAM | The referenced machine type was listed as 7.5 GiB | No live memory inventory was obtained |
| Linux distribution/kernel | Unknown for the historical nodes | Node inspection did not succeed |
| Storage/filesystem | Saved defaults used a 100 GB `pd-standard` persistent disk | No local SSD, deployed disk size, mounted filesystem or reflink support was established |
| Development workstation | Apple M2 Pro MacBook Pro, 12 CPU cores, 16 GB memory, arm64 macOS | Useful for portable development and tests; it cannot execute this Linux/KVM runtime |

The historical machine-type mapping was taken from [Google’s N1 documentation](https://docs.cloud.google.com/compute/docs/general-purpose-machines#n1_machine_types). It is retained to explain the earlier sizing discussion, not as a current deployment inventory or purchasing recommendation.

The discovery checked local SSH/cloud/Kubernetes configuration and available account access. No provider API was enabled and no cloud execution resource was provisioned during that discovery. Authentication and account-specific findings stay in the private working notes.

The historical 7.5 GiB VM setting could not hold the reference diagram’s 8 GiB chunk cache by itself, and its 100 GB disk setting was smaller than the pictured 2 TiB SSD cache. Those diagram sizes describe the source deployment; dabbleBox must size its caches around the actual host and workload.

## Linux capacity subsequently used

Implementation proceeded without waiting for cloud-account verification. A standard GitHub-hosted Linux runner supplied a real KVM validation environment. The successful run is recorded in [the baseline report](../results/2026-12-08/README.md) and [machine-readable environment record](../results/2026-12-08/environment.json).

| Requested detail | Observed in the recorded run |
| --- | --- |
| Number of hosts | One ephemeral validation VM |
| Bare metal or VM | VM reporting a KVM hypervisor, with nested KVM available to Firecracker |
| CPU | x86_64, 4 visible vCPUs, Intel Xeon 6975P-C |
| RAM | `15Gi` reported by `free -h` |
| Distribution/host kernel | Ubuntu 24.04 runner; `7.0.0-1018-aws` host kernel |
| Guest kernel | Pinned Linux `6.18.67` |
| Storage/filesystem | New 12 GiB file-backed XFS validation filesystem, reflinks enabled, 4 KiB blocks |
| Durable snapshot storage | Explicit local-directory backend |

This is evidence for an ephemeral validation machine, not an inventory of a persistent deployment fleet. The host kernel name does not establish a server in the project owner’s cloud account. Physical backing-storage performance was not characterized.

## Proposed host-validation sequence

1. **One host:** establish boot, execution, file access, consistent capture, independent warm/cold restores and cleanup. The recorded baseline completes this functional stage for one x86_64 configuration; adversarial and hard-crash testing remain open.
2. **Two matching hosts:** validate genuinely empty-cache restore, peer chunk exchange, a shared durable object store, locality-based placement and a lost peer. Pin the compatible VMM, guest kernel and CPU contract on both hosts.
3. **A third host when available:** exercise placement under competing load, drained or failed hosts, delayed reports and repeated bursts without conflating availability with cache locality.

Before enrolling another machine, collect its actual CPU, RAM, Linux kernel, filesystem, available storage, KVM access, cgroup v2 configuration, userfaultfd access, ublk/io_uring and FUSE support. Verify reflink behavior on the filesystem holding the VM state. A saved machine type, cloud credit balance or virtualization marketing label is not a substitute for these checks.

Reserve host resources for the agent, control service, helper processes and caches before admitting guest capacity. Production host guidance and the supported validation procedure are linked from [operations](../operations.md) and [validation](../validation.md).
