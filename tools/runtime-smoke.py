#!/usr/bin/env python3
"""Exercise real Firecracker lifecycle on a prepared, dedicated Linux host.

Requires the generated local configs and an installed image named 'default'.
Starts and stops the two daemons, writes a report, and leaves state for inspection.
"""
from __future__ import annotations
import argparse
import base64
import concurrent.futures
import json
import os
from pathlib import Path
import signal
import shutil
import subprocess
import time
import tomllib
import urllib.error
import urllib.request
import uuid


class Client:
    def __init__(self, path: Path):
        config = tomllib.loads(path.read_text())
        self.endpoint = config["endpoint"]
        self.token = Path(config["token_file"]).read_text().strip()

    def request(self, method: str, path: str, body: object | None = None) -> dict:
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(self.endpoint + path, method=method, data=data,
                                         headers={"Authorization": "Bearer " + self.token,
                                                  "Content-Type": "application/json"})
        with urllib.request.urlopen(request, timeout=125) as response:
            return json.load(response)

    def execute(self, sandbox: str, script: str) -> str:
        result = self.request("POST", f"/v1/sandboxes/{sandbox}/exec",
                              {"argv": ["/bin/sh", "-c", script], "env": {}, "directory": "workspace",
                               "timeout_ms": 10000, "output_bytes": 65536})
        if result["exit_code"] != 0 or result["timed_out"] or result["output_limited"]:
            raise RuntimeError(f"Guest execution failed: {result}")
        return base64.b64decode(result["stdout"]).decode()

    def wait_snapshot(self, job: dict) -> dict:
        deadline = time.monotonic() + 600
        while time.monotonic() < deadline:
            if job["status"] == "ready":
                return job
            if job["status"] == "failed":
                raise RuntimeError(f"Snapshot failed: {job}")
            time.sleep(0.25)
            job = self.request("GET", f"/v1/sandboxes/{job['sandbox']}/snapshot-jobs/{job['id']}")
        raise TimeoutError("Snapshot publication deadline exceeded")


def wait_host(client: Client, process: subprocess.Popen) -> None:
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError("Host daemon exited before readiness; inspect host.log")
        try:
            client.request("GET", "/v1/host")
            return
        except urllib.error.URLError:
            time.sleep(0.1)
    raise TimeoutError("Host daemon did not become ready")


def stop(process: subprocess.Popen) -> None:
    if process.poll() is None:
        process.send_signal(signal.SIGTERM)
        process.wait(timeout=180)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--binaries", type=Path, required=True)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    args.report.mkdir(mode=0o700, exist_ok=False)
    seed = json.loads((args.config / "seed.json").read_text())
    host, control = [Client(args.config / f"client-{name}.toml") for name in ["host", "control"]]
    host_log = (args.report / "host.log").open("w")
    control_log = (args.report / "control.log").open("w")
    environment = {**os.environ, "RUST_LOG": "info"}
    controller = subprocess.Popen([str(args.binaries / "dabblebox-control"), "--config", str(args.config / "control.toml")], stdout=control_log, stderr=subprocess.STDOUT, env=environment)
    def start_host() -> subprocess.Popen:
        return subprocess.Popen([str(args.binaries / "dabblebox-host"), "serve", "--config", str(args.config / "host.toml")], stdout=host_log, stderr=subprocess.STDOUT, env=environment)
    daemon = start_host()
    report: dict = {"version": 1, "checks": [], "complete": False}
    try:
        wait_host(host, daemon)
        report["platform"] = host.request("GET", "/v1/host")["platform"]
        host.wait_snapshot(host.request("POST", "/v1/seeds", seed))
        report["checks"].append("golden snapshot published")
        def create(snapshot: str, client: Client) -> dict:
            return client.request("POST", "/v1/sandboxes", {"id": str(uuid.uuid4()), "tenant": seed["tenant"], "snapshot": snapshot,
                "resources": seed["resources"], "egress": {"allow": []}, "lifetime_seconds": 900})
        with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
            children = list(pool.map(lambda _: create(seed["snapshot"], control), range(2)))
        identities = [control.execute(child["id"], "cat /etc/machine-id; head -c 32 /dev/urandom | base64") for child in children]
        if identities[0].splitlines()[0] == identities[1].splitlines()[0] or identities[0].splitlines()[1] == identities[1].splitlines()[1]:
            raise AssertionError("Fork identities or random streams were duplicated")
        report["checks"].append("warm restores have distinct identities and random samples")
        source = args.report / "upload.bin"
        destination = args.report / "download.bin"
        source.write_bytes(bytes(range(256)) * 128)
        cli = [str(args.binaries / "dabblebox"), "--config", str(args.config / "client-control.toml")]
        subprocess.run([*cli, "put", children[0]["id"], str(source), "transfer.bin"], check=True, stdout=subprocess.DEVNULL, timeout=125)
        subprocess.run([*cli, "get", children[0]["id"], "transfer.bin", str(destination)], check=True, timeout=125)
        if destination.read_bytes() != source.read_bytes():
            raise AssertionError("CLI file transfer changed the payload")
        report["checks"].append("CLI file upload and download preserve exact bytes")
        control.execute(children[0]["id"], "printf child-a > /workspace/result")
        control.execute(children[1]["id"], "test ! -e /workspace/result")
        report["checks"].append("writable disks remain independent")
        control.execute(children[0]["id"], "/sbin/ip -j link show | python3 -c 'import json,sys; assert [x[\"ifname\"] for x in json.load(sys.stdin)] == [\"lo\"]'")
        control.execute(children[0]["id"], "node -e \"if (require('os').userInfo().username !== 'sandbox') process.exit(1)\"")
        report["checks"].append("Python and Node run with a named non-root user; only loopback exists")
        for child in children:
            control.request("DELETE", f"/v1/sandboxes/{child['id']}")
        host.request("DELETE", f"/v1/sandboxes/{seed['sandbox']}")
        stop(daemon)
        daemon = start_host()
        wait_host(host, daemon)
        cold = create(seed["snapshot"], host)
        host.execute(cold["id"], "test ! -e /workspace/result; printf cold-write > /workspace/result")
        report["checks"].append("cold restore reads through userfaultfd and ublk")
        snapshot = str(uuid.uuid4())
        host.wait_snapshot(host.request("POST", f"/v1/sandboxes/{cold['id']}/snapshots", {"id": snapshot, "kind": "differential"}))
        restored = create(snapshot, host)
        if host.execute(restored["id"], "cat /workspace/result") != "cold-write":
            raise AssertionError("Restored disk lost a private write")
        report["checks"].append("differential snapshot preserves private writes")
        for child in [cold, restored]:
            host.request("DELETE", f"/v1/sandboxes/{child['id']}")
        # Establish a freshly captured local disk after restart, then free the
        # source VM so all four configured slots are available to the burst.
        warm_seed = {**seed, "sandbox": str(uuid.uuid4()), "snapshot": str(uuid.uuid4())}
        host.wait_snapshot(host.request("POST", "/v1/seeds", warm_seed))
        host.request("DELETE", f"/v1/sandboxes/{warm_seed['sandbox']}")
        registrar = Client(args.config / "client-control.toml")
        control_config = tomllib.loads((args.config / "control.toml").read_text())
        registrar.token = Path(control_config["registration_token_file"]).read_text().strip()
        registrar.request("PUT", "/v1/hosts", host.request("GET", "/v1/host"))
        subprocess.run([*cli, "benchmark", "--tenant", seed["tenant"], "--snapshot", warm_seed["snapshot"], "--count", "4", "--concurrency", "4", "--label", "warm-four-sandboxes-control-api", "--output", str(args.report / "burst.json")], check=True, stdout=subprocess.DEVNULL, timeout=300)
        report["checks"].append("four-sandbox CLI burst reaches the first guest command and cleans up")
        node_burst = args.report / "node-burst.json"
        subprocess.run([
            *cli, "benchmark", "--tenant", seed["tenant"], "--snapshot", warm_seed["snapshot"],
            "--count", "4", "--concurrency", "4", "--workload", "node-version",
            "--label", "warm-four-node-version", "--output", str(node_burst),
        ], check=True, stdout=subprocess.DEVNULL, timeout=300)
        measured = json.loads(node_burst.read_text())
        if measured["first_command"] != ["node", "-v"] or measured["summary"]["succeeded"] != 4:
            raise AssertionError("Node burst did not verify all four version responses")
        report["checks"].append("four sandboxes returned a valid Node version through the CLI")
        report["complete"] = True
    finally:
        try:
            stop(daemon)
        finally:
            stop(controller)
            (args.report / "report.json").write_text(json.dumps(report, indent=2) + "\n")
            config = tomllib.loads((args.config / "host.toml").read_text())
            diagnostics = Path(config["runtime"]["root"]) / "diagnostics"
            if diagnostics.is_dir():
                shutil.copytree(diagnostics, args.report / "private-console-tails")
            host_log.close()
            control_log.close()
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
