#!/usr/bin/env python3
"""Write a new single-host configuration using explicit local durable storage.

This provisions no cloud resources. Run on the Linux host after building binaries
and the guest kernel. An existing output directory is never overwritten.
"""
from __future__ import annotations
import argparse
import json
from pathlib import Path
import subprocess
import uuid


def quoted(value: object) -> str:
    return json.dumps(str(value))


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--state-root", type=Path, required=True)
    parser.add_argument("--binaries", type=Path, required=True)
    parser.add_argument("--firecracker-directory", type=Path, required=True)
    parser.add_argument("--kernel", type=Path, required=True)
    parser.add_argument("--cgroup-parent", default="system.slice/dabblebox-host.service/vms")
    parser.add_argument("--vcpus", type=int, required=True)
    parser.add_argument("--memory-mib", type=int, required=True)
    parser.add_argument("--scratch-gib", type=int, required=True)
    args = parser.parse_args()
    if min(args.vcpus, args.memory_mib, args.scratch_gib) <= 0:
        parser.error("all capacity limits must be positive")
    output, root, binaries, firecracker, kernel = [path.resolve() for path in [args.output, args.state_root, args.binaries, args.firecracker_directory, args.kernel]]
    platform = json.loads(subprocess.run([str(binaries / "dabblebox-host"), "doctor", "--kernel", str(kernel)], check=True, capture_output=True, text=True, timeout=60).stdout)
    output.mkdir(mode=0o700, exist_ok=False)
    root.mkdir(mode=0o700, exist_ok=True)
    secrets = output / "secrets"
    subprocess.run([str(binaries / "dabblebox"), "keygen", str(secrets)], check=True, timeout=30)
    maximum_sandboxes = min(args.vcpus, 8192)
    def storage(role: str) -> str:
        return f'''[storage]
root_key_file = {quoted(secrets / 'root.key')}
cache_directory = {quoted(root / (role + '-cache'))}
memory_cache_bytes = 268435456
disk_cache_bytes = 8589934592
disk_cache_entries = 10000
manifest_cache_entries = 128
concurrent_fetches = 64
timeout_ms = 30000
peers = []
[storage.durable]
kind = "directory"
path = {quoted(root / 'objects')}
'''
    host = f'''host_id = {quoted(uuid.uuid4())}
listen = "127.0.0.1:7401"
advertised_url = "http://127.0.0.1:7401"
api_token_file = {quoted(secrets / 'host.token')}
peer_token_file = {quoted(secrets / 'peer.token')}
maximum_sandboxes = {maximum_sandboxes}
maximum_requests = 128
maximum_records = 10000
maximum_snapshot_jobs = 128
maximum_snapshot_bytes = 68719476736
fetch_bytes_per_second = 104857600
busy_penalty_per_vcpu_ms = 5
request_timeout_ms = 120000
snapshot_timeout_ms = 600000
[capacity]
vcpus = {args.vcpus}
memory_mib = {args.memory_mib}
scratch_bytes = {args.scratch_gib * 1024**3}
[control_plane]
endpoint = "http://127.0.0.1:7400"
token_file = {quoted(secrets / 'registration.token')}
heartbeat_seconds = 3
[runtime]
root = {quoted(root)}
firecracker = {quoted(firecracker / 'firecracker')}
jailer = {quoted(firecracker / 'jailer')}
kernel = {quoted(kernel)}
cgroup_parent = {quoted(args.cgroup_parent)}
uid_start = 20000
startup_timeout_ms = 30000
shutdown_timeout_ms = 10000
proxy_connections = 32
proxy_timeout_ms = 300000
[runtime.platform]
'''
    host += ''.join(f'{key} = {json.dumps(value)}\n' for key, value in platform.items() if value is not None)
    host += storage("host")
    control = f'''listen = "127.0.0.1:7400"
api_token_file = {quoted(secrets / 'api.token')}
host_token_file = {quoted(secrets / 'host.token')}
registration_token_file = {quoted(secrets / 'registration.token')}
database = {quoted(root / 'control.sqlite')}
maximum_hosts = 32
maximum_records = 10000
maximum_requests = 128
lease_seconds = 15
request_timeout_ms = 120000
''' + storage("control")
    for name, text in [("host.toml", host), ("control.toml", control)]:
        (output / name).write_text(text)
    for role, port, token in [("host", 7401, "host"), ("control", 7400, "api")]:
        (output / f"client-{role}.toml").write_text(f'endpoint = "http://127.0.0.1:{port}"\ntoken_file = {quoted(secrets / (token + ".token"))}\ntimeout_ms = 125000\n')
    seed = {"sandbox": str(uuid.uuid4()), "snapshot": str(uuid.uuid4()), "tenant": "default", "image": "default", "resources": {"vcpus": 1, "memory_mib": 256, "scratch_bytes": 4 * 1024**3}, "egress": {"allow": []}}
    (output / "seed.json").write_text(json.dumps(seed, indent=2) + "\n")
    print(output)


if __name__ == "__main__":
    main()
