# dad-sandbox ARM64 benchmark

Two Graviton4 bare-metal hosts ran Firecracker 1.18.0 in the same availability zone. Each guest had 2 vCPUs, 4 GiB RAM and a 64 GiB writable disk. S3 Standard held durable snapshots. The startup test issued 100 creates in one burst. Each timer stopped when the client received a successful Node version from that guest. These timings use the implementation at [4a9c503](https://github.com/derekdeming/dabble-box/commit/4a9c50321dd6c3ce21feeb3817d55242c36bfd7a).

| Measurement | dad-sandbox | Corebox, author-reported |
| --- | ---: | ---: |
| 100 simultaneous creates, `node -v` TTI p50 | 5.278 s | 24 ms |
| TTI p95 among successful attempts | 5.288 s | Unpublished |
| Successful commands / attempts | 100/100 | Unpublished |
| Burst start until all 100 commands finished | 5.302 s | Unpublished |
| Published parent snapshot to all 32 children ready | 1.311 s, 32/32 | Under 200 ms for 32 forks |
| Warm host, median readiness for 20 children | 1.191 s | 29 ms |
| Cold host, median readiness for 20 children | 2.108 s | 293 ms |
| Full capture request to durable READY | 27 min 14 s | Unpublished |
| Full capture VM pause | 8.77 s | Unpublished |

The fork timer began after the parent snapshot became durable. Corebox gives no start boundary for its 32-fork figure. Both systems report a 100-way TTI median. Corebox does not specify its guest allocation, host occupancy or client placement in that result. [Corebox measurements](https://www.coreauto.com/some-assembly-required)

## Component measurements after code changes

| Measurement | Before | After | Test conditions |
| --- | ---: | ---: | --- |
| File ingestion | 797.5 ms | 143.9 ms | 128 MiB plus 257 bytes, 33 chunk positions, five distinct contents, loopback S3 fixture |
| Create through first command, p50 | 78.9 ms | 71.8 ms | 100 concurrent clients, release controller with SQLite and two immediate HTTP stub hosts. Median of 15 burst medians. |

The storage change writes each distinct chunk once per capture. The controller change reuses host HTTP connections. The values above isolate those operations. A new ARM64 run must measure their effect on VM TTI and full-size snapshot durability. [Storage measurements](https://github.com/derekdeming/dabble-box/pull/1) · [Controller measurements](https://github.com/derekdeming/dabble-box/pull/2) · [Benchmark command and report fields](../../validation.md#benchmarks)
