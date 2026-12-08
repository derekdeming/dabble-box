# API v1 and CLI

All routes below use bearer authentication. The installation API key is an administrative credential. Host registration and cached-chunk reads use separate tokens. Remote origins require HTTPS; unencrypted HTTP is accepted only on numeric loopback addresses.

Every mutating HTTP call may include a UUID `x-request-id` for trace correlation. That header is not an execution retry guarantee. The sandbox ID and complete create body define create idempotency; the snapshot ID, source sandbox and snapshot kind define snapshot-job identity. Reusing an identity for a different operation is rejected.

## Routes

| Method and path | Control | Host | Contract |
| --- | --- | --- | --- |
| `POST /v1/sandboxes` | Yes | Yes | `CreateSandbox` → `SandboxView` |
| `GET /v1/sandboxes?after=UUID&limit=100` | Yes | Yes | `SandboxPage`, UUID cursor, limit 1–1000 |
| `GET /v1/sandboxes/{id}` | Yes | Yes | Current `SandboxView` |
| `DELETE /v1/sandboxes/{id}` | Yes | Yes | Confirmed terminal state, or explicit failure |
| `POST /v1/sandboxes/{id}/exec` | Yes | Yes | `ExecRequest` → `ExecResult` |
| `PUT /v1/sandboxes/{id}/files` | Yes | Yes | Relative path and base64 data |
| `GET /v1/sandboxes/{id}/files?path=...&max_bytes=...` | Yes | Yes | Base64 data, up to 2 MiB |
| `POST /v1/sandboxes/{id}/snapshots` | Yes | Yes | Snapshot ID and `full`/`differential` → job |
| `GET /v1/sandboxes/{id}/snapshot-jobs/{snapshot}` | Yes | Yes | Current job |
| `GET /v1/snapshots/{tenant}/{snapshot}` | Yes | Yes | Authenticated published manifest |
| `POST /v1/seeds` | No | Yes | Boot an installed image and capture a golden snapshot |
| `GET /v1/host` | No | Yes | Compatibility, capacity and cache report |
| `PUT /v1/hosts` | Registration token | No | Monotonic host heartbeat |
| `GET /v1/cache/{tenant}/{chunk}` | No | Peer token | Encrypted locally cached chunk; no recursive fetch |

Wire types live in `crates/core/src/protocol.rs`. Unknown fields are rejected. Configuration files likewise reject unknown fields. Public HTTP paths, the guest framing protocol, manifests and persisted journals have explicit versions.

`SandboxView.resources_released` is the cleanup acknowledgement used by the controller. A terminal state alone does not prove that devices, mounts and processes are gone. `revision` orders observations. `generation` identifies guest admission state. `SnapshotJob.reserved_bytes` is conservative local capture admission accounting; it is not a compressed storage measurement.

## Client setup

```toml
endpoint = "https://YOUR_CONTROL_ORIGIN"
token_file = "/PRIVATE_PATH/api.token"
timeout_ms = 125000
```

The CLI reads this with `dabblebox --config client.toml ...`. There is no hidden environment-variable token or provider-account dependency. `dabblebox keygen NEW_DIRECTORY` produces a private directory with independent tokens and a storage key without contacting a cloud service.

## Create and run

```sh
dabblebox --config client.toml create --tenant default --snapshot SNAPSHOT_UUID \
  --id REQUESTED_SANDBOX_UUID --lifetime-seconds 300
dabblebox --config client.toml inspect SANDBOX_UUID
dabblebox --config client.toml exec SANDBOX_UUID --timeout-ms 10000 -- \
  python3 -c 'print(6 * 7)'
dabblebox --config client.toml put SANDBOX_UUID local.txt input.txt
dabblebox --config client.toml get SANDBOX_UUID result.txt ./result.txt
dabblebox --config client.toml delete SANDBOX_UUID
```

The CLI derives CPU, memory and scratch sizes from the selected snapshot because device state must match the restored VM configuration. Paths for file transfers are relative to the configured guest workspace. Absolute paths, traversal, symlinks and magic links are rejected at the file-service boundary. Downloads refuse to overwrite an existing local file.

Execution sends an argument vector, an explicit environment map, a relative working directory, a timeout and a combined stdout/stderr byte limit. A nonzero exit, timeout or output limit makes the CLI exit unsuccessfully after printing the structured result. Maximum execution time is one hour, maximum combined output is 2 MiB, and the command deadline must fit inside the host's HTTP deadline.

To permit specific outbound destinations, repeat `--allow pypi.org:443` or equivalent exact rules when creating a sandbox. Redirect destinations need their own entries. New forks default to empty egress; the CLI does not silently copy network permissions.

## Snapshot and fork

```sh
dabblebox --config client.toml snapshot SANDBOX_UUID --kind full --wait-seconds 600
dabblebox --config client.toml fork SANDBOX_UUID --copies 8 --concurrency 8
dabblebox --config client.toml snapshot-info default SNAPSHOT_UUID
```

The fork command captures and publishes one full snapshot, then restores independent children. It prints every child ID, including failed or uncertain creates, and retains successful children for use. This command’s total duration includes publication; it is not a claim about a local unpublished fork fast path. The benchmark command creates from an already published snapshot instead.

Snapshots require idle commands and file transfers. Full captures establish a new differential base. A rejected busy snapshot must leave the running VM intact. An error after quiescence starts makes state uncertain and causes the host to stop that VM.

## Retries and failures

- Retry creation only with the same sandbox ID and identical body. The control plane keeps the original host assignment; it does not allocate another VM on an unknown outcome.
- Inspect snapshot jobs by their published identities after a client timeout. Only READY permits restore.
- Commands are not automatically retried. A connection failure may happen after a command made changes. Decide at the application level whether the command itself is idempotent.
- `503` indicates unavailable capacity or an uncertain host result. A request deadline can produce `504`. Authentication failures return `401`. Some framework-level malformed-path/query/body rejections use Axum’s standard error body rather than the domain error JSON.
- Host journals, command history and snapshot jobs have explicit capacity limits. Exhaustion is surfaced; no work or history is silently dropped to admit more.

The current API has no interactive PTY, streaming execution, tenant-level end-user RBAC, image registry push endpoint or automatic snapshot garbage collector. Those are separate features, not implied by the lifecycle methods above.
