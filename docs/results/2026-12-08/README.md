# First validated dabbleBox baseline

The native Linux experiment completed successfully on **2026-12-08**. Both the [real microVM workflow](https://github.com/derekdeming/dabble-box/actions/runs/48025336999) and [focused correctness/lint workflow](https://github.com/derekdeming/dabble-box/actions/runs/48025337035) passed for implementation commit [`fcb69be`](https://github.com/derekdeming/dabble-box/commit/fcb69be7d56ed32dcf3e355a6bed84da0685583b).

The correctness workflow runs 18 focused Rust tests, two image-builder tests, Linux compilation, Rustfmt, Clippy with warnings treated as errors, tooling syntax checks and guest configuration validation. The end-to-end workflow additionally ran real Firecracker processes and the actual CLI.

## Observed environment

| Property | Value for this run |
| --- | --- |
| Host count | One ephemeral standard GitHub-hosted Linux VM |
| Runner image | Ubuntu 24.04 |
| CPU | 4 visible vCPUs; Intel Xeon 6975P-C |
| RAM | `15Gi` reported by `free -h` |
| Hypervisor | KVM, with nested KVM available to Firecracker |
| Host kernel | `7.0.0-1018-aws` |
| Guest kernel | Pinned Linux `6.18.67` |
| Firecracker / jailer | Pinned `1.18.0` |
| Sandbox allocation | 1 vCPU, 256 MiB RAM, 4 GiB logical writable disk |
| Host test filesystem | New 12 GiB file-backed XFS, reflinks enabled, 4 KiB blocks |
| Durable storage | Explicit local-directory backend |
| API path | CLI → control plane → host → guest; services and client colocated |

The host kernel's `aws` suffix is the observed kernel build name. This experiment did not provision a server in the repository owner's AWS account. GitHub's standard runners for public repositories are [free compute](https://docs.github.com/en/billing/concepts/product-billing/github-actions). Evidence is kept in job logs; reusable build caches remain within the repository's included cache allowance.

## Checks that passed

1. Boot the four-layer image and publish an authenticated golden snapshot.
2. Restore independent warm children with distinct machine IDs and kernel random samples.
3. Upload and download a binary file through the CLI with exact byte equality.
4. Write in one sandbox and verify another sandbox's filesystem is unchanged.
5. Run Python and Node with a named non-root user, and verify the guest exposes only loopback networking.
6. Restart the host daemon and restore through userfaultfd and ublk.
7. Publish a differential snapshot of that restored guest and restore its private disk writes.
8. Create four sandboxes concurrently through the CLI/control plane, execute the first command in each, and clean up all four.

The restart retained encrypted SSD chunks and removed in-memory warm-disk references. It demonstrates the demand-loading adapters and restart path, rather than a remote object-store cold miss. The raw completion record is [runtime.json](runtime.json).

## Four-sandbox burst

This is one small functional baseline with four requests at concurrency four, from a freshly published local snapshot. Every sandbox stayed allocated until all four first-command attempts completed. Cleanup happened afterward. There were **zero creation/execution failures and zero cleanup failures**.

| Timing boundary | Minimum | Median | Maximum |
| --- | ---: | ---: | ---: |
| API request to sandbox ready | 240.0 ms | 241.7 ms | 247.8 ms |
| API request to successful `/bin/true` | 292.7 ms | 293.0 ms | 293.0 ms |

All four were interactive **293.1 ms after the burst began**. Individual request start offsets are included in [burst.json](burst.json); [environment.json](environment.json) records provenance. The total-burst value is the largest `started_ms + interactive_ms` among the four successful samples.

This single run is too small for a tail-latency SLO or a fleet-capacity claim. It does not reproduce the reference blog's 32-fork/100-sandbox measurements. Multi-host peer traffic, remote S3/S3 Express, aarch64, hostile workloads, hard-crash fault injection and larger repeated bursts remain release-validation work described in [the validation guide](../../validation.md).
