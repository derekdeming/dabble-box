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

The storage change writes each distinct chunk once per capture. The controller change reuses host HTTP connections. [Storage measurements](https://github.com/derekdeming/dabble-box/pull/1) · [Controller measurements](https://github.com/derekdeming/dabble-box/pull/2)

## Full-size ARM64 reruns

The follow-up hosts used the same ARM64 image and guest allocation. Both ran the storage change. The first burst used the original controller. The next two used the pooled controller, with guests deleted between bursts. Host caches and load can change between runs. Each burst issued 100 creates with one command attempt per guest.

| 100-way `node -v` | Successful commands | TTI p50 | TTI p95 | All 100 interactive |
| --- | ---: | ---: | ---: | ---: |
| Original ARM64 baseline | 100/100 | 5.278 s | 5.288 s | 5.302 s |
| Original controller on follow-up hosts | 100/100 | 3.045 s | 3.055 s | 3.068 s |
| Pooled controller, first burst | 100/100 | 5.276 s | 5.354 s | 5.363 s |
| Pooled controller, second burst | 43/100 | 2.808 s | 2.812 s | Never reached |

The second pooled burst lost all 57 remote-host starts. Its percentiles cover the 43 successful guests. The real bursts show no reproducible TTI gain from connection pooling. In the first pooled burst the controller's median host execution call took 3.327 s. The median assignment lookup for those commands took 191 ms. [Per-request timings and revisions](arm64-follow-up.json)

| Full VM snapshot | Original | After chunk deduplication |
| --- | ---: | ---: |
| Capture request to durable READY | 27 min 14 s | 88.58 s |
| VMM pause completion to resume completion | 8.77 s | 10.09 s |

Each column contains one 4 GiB memory and 64 GiB disk capture to S3. The original guest held a 4 MiB test file and a live process witness. The follow-up guest had run `node -v` twice. Publication completed sooner while the VM pause stayed around ten seconds. [Capture measurements](arm64-follow-up.json) · [Benchmark command and report fields](../../validation.md#benchmarks)
