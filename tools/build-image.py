#!/usr/bin/env python3
"""Build a guest from trusted Ubuntu packages and four reproducible EROFS input trees.

Run as root on Linux. Every output is confined to a newly created build directory;
no host block device is formatted or mounted. Package versions are recorded, not
silently claimed to be pinned. EROFS bytes are reproducible from identical trees.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import stat
import subprocess
import uuid


def run(*args: str | Path, timeout: int = 1800) -> str:
    result = subprocess.run([str(arg) for arg in args], check=True, text=True,
                            stdout=subprocess.PIPE, timeout=timeout,
                            env={**os.environ, "DEBIAN_FRONTEND": "noninteractive", "LC_ALL": "C"})
    return result.stdout


def digest(path: Path) -> str:
    with path.open("rb") as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def entries(root: Path) -> dict[Path, os.stat_result]:
    return {path.relative_to(root): path.lstat() for path in root.rglob("*")}


def same(left: Path, right: Path, a: os.stat_result, b: os.stat_result) -> bool:
    if (a.st_mode, a.st_uid, a.st_gid, a.st_rdev) != (b.st_mode, b.st_uid, b.st_gid, b.st_rdev):
        return False
    if stat.S_ISREG(a.st_mode):
        return a.st_size == b.st_size and digest(left) == digest(right)
    if stat.S_ISLNK(a.st_mode):
        return os.readlink(left) == os.readlink(right)
    return True


def copy_entry(source: Path, target: Path, metadata: os.stat_result) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    if stat.S_ISDIR(metadata.st_mode):
        target.mkdir(exist_ok=True)
    elif stat.S_ISLNK(metadata.st_mode):
        target.symlink_to(os.readlink(source))
    elif stat.S_ISREG(metadata.st_mode):
        shutil.copy2(source, target)
    elif stat.S_ISCHR(metadata.st_mode) or stat.S_ISBLK(metadata.st_mode) or stat.S_ISFIFO(metadata.st_mode):
        os.mknod(target, metadata.st_mode, metadata.st_rdev)
    else:
        raise ValueError(f"Unsupported image entry: {source}")
    os.chown(target, metadata.st_uid, metadata.st_gid, follow_symlinks=False)
    if not target.is_symlink():
        shutil.copystat(source, target, follow_symlinks=False)


def difference(base: Path, changed: Path, destination: Path) -> None:
    """Represent package additions/updates/deletions as an OverlayFS lower layer."""
    old, new = entries(base), entries(changed)
    for path, metadata in new.items():
        if path in old and same(base / path, changed / path, old[path], metadata):
            continue
        copy_entry(changed / path, destination / path, metadata)
    deleted = set(old) - set(new)
    for path in sorted(deleted):
        if any(parent in deleted for parent in path.parents):
            continue
        if any(parent in new and not stat.S_ISDIR(new[parent].st_mode) for parent in path.parents):
            # Replacing a directory hides all of its former children. Never create
            # whiteouts through its replacement symlink into the build host.
            continue
        target = destination / path
        target.parent.mkdir(parents=True, exist_ok=True)
        os.mknod(target, stat.S_IFCHR | 0o600, os.makedev(0, 0))
    # Parent directory ownership must not depend on which changed child appeared first.
    for path in sorted(entries(destination), key=lambda value: len(value.parts), reverse=True):
        source = changed / path
        if source.is_dir() and not source.is_symlink():
            metadata = source.stat()
            os.chown(destination / path, metadata.st_uid, metadata.st_gid)
            shutil.copystat(source, destination / path)


def package_cleanup(root: Path) -> None:
    for relative in ["var/lib/apt/lists", "var/cache/apt/archives", "var/log"]:
        target = root / relative
        shutil.rmtree(target)
        target.mkdir(parents=True)
    (root / "etc/machine-id").write_text("")


def repository_layer(source: Path, destination: Path, uid: int, gid: int) -> None:
    target = destination / "workspace"
    shutil.copytree(source, target, symlinks=True)
    os.chown(target, uid, gid)
    for path in target.rglob("*"):
        if not (path.is_file() or path.is_dir() or path.is_symlink()):
            raise ValueError(f"Repository layer contains a special file: {path}")
        os.chown(path, uid, gid, follow_symlinks=False)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--guest-binary", type=Path, required=True)
    parser.add_argument("--guest-config", type=Path, required=True)
    parser.add_argument("--repository", type=Path, required=True)
    parser.add_argument("--changes", type=Path, required=True,
                        help="Files to overlay in /workspace; use an empty directory for the golden base")
    parser.add_argument("--packages", default="python3,nodejs,git,curl")
    parser.add_argument("--disk-mib", type=int, default=4096)
    parser.add_argument("--epoch", type=int, default=0)
    args = parser.parse_args()
    if platform.system() != "Linux" or os.geteuid() != 0:
        parser.error("Run as root on a Linux build machine")
    if not 512 <= args.disk_mib <= 65536 or args.epoch < 0:
        parser.error("disk-mib must be within 512..=65536 and epoch nonnegative")
    with args.guest_binary.open("rb") as binary:
        if binary.read(4) != b"\x7fELF":
            parser.error("guest-binary must be a Linux ELF executable")
    import tomllib
    config = tomllib.loads(args.guest_config.read_text())
    if config.get("layered") is not True:
        parser.error("this builder requires layered=true in the guest config")
    run(args.guest_binary.resolve(), "--config", args.guest_config.resolve(), "--check-config")
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=False, exist_ok=False)
    trees = output / "trees"
    trees.mkdir()
    base, tools, repository, changes = [trees / name for name in ["base", "tools", "repository", "changes"]]
    for directory in [tools, repository, changes]:
        directory.mkdir()
    arch = {"x86_64": "amd64", "aarch64": "arm64"}[platform.machine()]
    mirror = "https://archive.ubuntu.com/ubuntu" if arch == "amd64" else "https://ports.ubuntu.com/ubuntu-ports"
    run("debootstrap", f"--arch={arch}", "--variant=minbase", "--include=iproute2,ca-certificates,util-linux,passwd", "noble", base, mirror)
    (base / "etc/dabblebox").mkdir()
    shutil.copy2(args.guest_binary, base / "sbin/dabblebox-init")
    shutil.copy2(args.guest_config, base / "etc/dabblebox/guest.toml")
    (base / "usr/sbin/policy-rc.d").write_text("#!/bin/sh\nexit 101\n")
    (base / "usr/sbin/policy-rc.d").chmod(0o755)
    for directory in ["workspace", "home/sandbox", "tmp"]:
        (base / directory).mkdir(parents=True, exist_ok=True)
    uid, gid = config["workload_uid"], config["workload_gid"]
    run("chroot", base, "groupadd", "--gid", str(gid), "sandbox")
    run("chroot", base, "useradd", "--uid", str(uid), "--gid", str(gid), "--home-dir", "/home/sandbox", "--shell", "/bin/sh", "--no-create-home", "sandbox")
    os.chown(base / "workspace", uid, gid)
    os.chown(base / "home/sandbox", uid, gid)
    (base / "tmp").chmod(0o1777)
    security = "https://security.ubuntu.com/ubuntu" if arch == "amd64" else mirror
    sources = [f"deb [signed-by=/usr/share/keyrings/ubuntu-archive-keyring.gpg] {origin} {suite} main universe" for origin, suite in [(mirror, "noble"), (mirror, "noble-updates"), (security, "noble-security")]]
    (base / "etc/apt/sources.list").write_text("\n".join(sources) + "\n")
    run("chroot", base, "apt-get", "update")
    run("chroot", base, "apt-get", "upgrade", "--yes")
    package_cleanup(base)
    expanded = output / "tool-root"
    run("cp", "--archive", base, expanded)
    run("chroot", expanded, "apt-get", "update")
    packages = args.packages.split(",")
    if any(not package or package.startswith("-") for package in packages):
        parser.error("invalid package name")
    run("chroot", expanded, "apt-get", "install", "--yes", "--no-install-recommends", *packages)
    versions = run("chroot", expanded, "dpkg-query", "--show", "--showformat=${Package}\t${Version}\n")
    package_cleanup(expanded)
    difference(base, expanded, tools)
    repository_layer(args.repository, repository, uid, gid)
    repository_layer(args.changes, changes, uid, gid)
    layers = []
    hashes = {}
    for name, tree in [("base", base), ("tools", tools), ("repository", repository), ("changes", changes)]:
        file = output / f"{name}.erofs"
        identity = str(uuid.uuid5(uuid.NAMESPACE_URL, f"dabblebox/v1/layer/{name}"))
        run("mkfs.erofs", "-T", str(args.epoch), "-U", identity, "-b", "4096", "-E", "^inline_data", file, tree)
        layers.append({"name": name, "file": file.name})
        hashes[file.name] = digest(file)
    disk = output / "root.ext4"
    with disk.open("xb") as file:
        file.truncate(args.disk_mib * 1024 * 1024)
    run("mkfs.ext4", "-F", "-b", "4096", "-E", "lazy_itable_init=0,lazy_journal_init=0", "-d", base, disk)
    hashes[disk.name] = digest(disk)
    (output / "image.json").write_text(json.dumps({"version": 1, "rootfs": disk.name, "layers": layers}, indent=2) + "\n")
    (output / "build.json").write_text(json.dumps({"version": 1, "architecture": platform.machine(), "epoch": args.epoch, "packages": versions.splitlines(), "sha256": hashes}, indent=2) + "\n")
    print(output / "image.json")


if __name__ == "__main__":
    main()
