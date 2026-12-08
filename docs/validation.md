# Validation and release gates

Builds, portable contract tests, kernel adapter tests and actual microVM experiments answer different questions. Keep their evidence separate.

The [four-guest validation run](results/2026-12-08/README.md) records the x86 workflow and raw samples. The [ARM64 results](results/2026-12-08/arm64.md) cover 100 simultaneous starts, fork readiness and durable snapshots.

## Focused automated checks

```sh
cargo fmt --all --check
cargo test --locked -p dabblebox-core --test contracts
cargo test --locked -p dabblebox-storage --test integrity
cargo test --locked -p dabblebox-runtime --test io
cargo test --locked -p dabblebox-control --test reservations
cargo test --locked -p dabblebox-api --test admission
# Linux, including the host feature:
cargo test --locked -p dabblebox-runtime --test disk
cargo test --locked -p dabblebox-runtime --lib linux::memory::tests
cargo test --locked -p dabblebox-runtime --lib linux::ublk::tests
python3 -m unittest discover -s tools/tests -v
```

These exercise restore gates, boundary validation, tenant/authentication checks, exact cross-chunk reads, publication ordering, bounded process I/O, concurrent/idempotent reservations, host fencing, locality and leases, HTTP admission/deadlines, partial disk writes, and sparse memory diffs containing deliberately written zero pages. The Linux disk tests do not require KVM and do not prove ublk or Firecracker device behavior.

The `Rust checks` workflow compiles the actual Linux host and guest adapters, runs these named targets, checks formatting and lints the service and Linux adapter crates. It also checks build-tool syntax and validates the sample guest configuration. It does not run an unrestricted backend test suite.

## Real Linux validation

The manually dispatched `Linux microVM validation` workflow checks for KVM, userfaultfd, ublk and FUSE **before** building. It builds pinned binaries/kernel, constructs a four-layer image, creates a new disposable XFS filesystem image, and runs `tools/runtime-smoke.py`. It never formats an existing host block device. If a required capability is absent, the workflow fails explicitly instead of running a substitute implementation.

The smoke experiment covers golden publication, warm restores, distinct machine IDs and random samples, independent writable disks, Python and Node with a named non-root user, loopback-only networking, CLI file transfers, a cold restore after host restart, differential disk-state preservation and a four-sandbox CLI burst. The restart removes in-memory warm-disk references while retaining the encrypted SSD cache: it validates userfaultfd/ublk demand loading, not an object-store cold-miss benchmark. The workflow prints bounded service logs and machine-readable reports into the job log. `complete: true` and a successful workflow are both required to call the experiment passed. Configuration, keys and snapshot bytes are not printed as evidence.

Run the same script on a prepared dedicated host:

```sh
sudo tools/runtime-smoke.py --config /etc/dabblebox \
  --binaries "$PWD/target/release" --report "$PWD/.local/runtime-report"
```

Installed host/control services must be stopped first. The script needs the generated local config and an image installed as `default`. It starts and stops the services and retains artifacts for inspection. Running it on a shared execution fleet is outside its scope.

## Benchmarks

```sh
dabblebox --config client.toml benchmark --tenant default \
  --snapshot SNAPSHOT_UUID --count 100 --concurrency 100 \
  --workload node-version --label warm-node-100 --output burst.json
```

**100-way time to interactive (TTI)** starts at each client's create request and ends when the client receives a successful `node -v` response. The CLI checks the exit status and the returned version. Each guest stays allocated until all attempts finish. Cleanup runs after the timing window. The default workload, `noop`, runs `/bin/true` for the four-way smoke test.

| Report field | What it measures |
| --- | --- |
| `first_command` | Exact guest command and arguments |
| `summary.tti_p50_ms` | Median TTI among successful attempts |
| `summary.tti_p95_ms`, `summary.tti_p99_ms` | Nearest-rank TTI among successful attempts |
| `summary.succeeded`, `summary.attempted` | Count of guests that returned the expected result and total attempts |
| `summary.all_interactive_ms` | Time from burst start until every first command succeeds. A failed attempt makes this field `null`. |
| `summary.cleanup_failures` | Count of deletes that returned an error |

The report also keeps the raw samples, errors, sandbox IDs, request start offsets and create-to-ready times. A create, command or cleanup failure makes the CLI exit unsuccessfully after it writes the report. For repeat runs, record the guest image, resource allocation, host CPU/kernel, VMM, filesystem, durable store, host occupancy, cache state and client location. The reference workload launches 100 sandboxes together and runs Node. [ComputeSDK benchmark source](https://github.com/computesdk/benchmarks/blob/c211311c311cd7ad3f84d38e78b043ac3280d7fe/benchmarks/sandbox/tti.bench.ts)

Set `RUST_LOG=dabblebox_control=debug` on the controller to record successful create and command timings in microseconds. A create record measures manifest lookup, capacity reservation, the host create call, and the ready-state database write. A command record measures the assignment lookup and the host call. Use the sandbox ID and host ID to compare requests from the same burst.

### Snapshot timing

Start the **durable snapshot** timer when the client requests capture. Stop it when the job reports `Ready` after the manifest and authenticated READY marker reach durable storage. Measure **VM pause** from the VMM's pause completion to its resume completion. Also record whether a restored child verifies a disk write and live process state. A first-command time, file ingestion time or workspace-only checkpoint measures a different operation.

## Before a production release

The following are required evidence, not completed checkboxes:

- Exercise restore and fork on every supported host/CPU/kernel compatibility group, including aarch64 if offered.
- Run multi-host peer-cache reads, S3 and optional S3 Express with authenticated corruption, partial upload, host loss and delayed-heartbeat fault injection.
- Validate cgroup OOM behavior, CPU fairness, process-tree cleanup, device/mount cleanup, disk-full handling and restart while capture/publication is in progress.
- Validate cooperative service hooks with real long-running applications, including PRNGs, external leases and disconnected sockets. A random-sample uniqueness test is not a proof of arbitrary clone safety.
- Test DNS rebinding and prohibited-address cases end to end, filesystem escape attempts, malformed vsock framing, and adversarial guest behavior.
- Review the cryptographic format, key lifecycle, admin authorization model, privileged host operations and shared-page side channels independently.
- Establish retention/garbage-collection rules and backup/recovery procedures. Define the control-plane availability target before adding HA.
- Publish reproducible burst and steady-state reports on the actual validation machines before claiming the article’s latency or density.

Until these gates are satisfied, treat this repository as an implementation preview suitable for dedicated validation hosts.
