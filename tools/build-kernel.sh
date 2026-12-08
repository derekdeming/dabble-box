#!/usr/bin/env bash
# Native Linux build. Downloads are pinned and authenticated by committed SHA-256 digests.
set -euo pipefail
[[ $(uname -s) == Linux ]] || { echo 'Build the guest kernel on Linux.' >&2; exit 1; }
[[ $# == 1 ]] || { echo 'usage: tools/build-kernel.sh NEW_OUTPUT_DIRECTORY' >&2; exit 1; }
output=$(realpath -m "$1")
[[ ! -e "$output" ]] || { echo 'Output directory already exists.' >&2; exit 1; }
mkdir -p "$output"
architecture=$(uname -m)
case "$architecture" in
  x86_64) config_hash=ba22401a0c7292a4c024ebcd10a562d4a1f1bfd2faed671406d3b159c0cf5215; target=vmlinux ;;
  aarch64) config_hash=35cce8e8b754a84523ca20dc068fc3f8f03a15523be36a8623bad54e11972e2a; target=Image ;;
  *) echo 'Unsupported architecture.' >&2; exit 1 ;;
esac
version=6.18.67
curl --fail --location --proto '=https' --max-time 600 --output "$output/linux.tar.xz" "https://cdn.kernel.org/pub/linux/kernel/v6.x/linux-$version.tar.xz"
printf '%s  %s\n' 5101aecb9198c8153f6915b5f5186333b8e5f01b7f19ae465f39c14dc3a0a54c "$output/linux.tar.xz" | sha256sum --check --status
tar --extract --xz --file "$output/linux.tar.xz" --directory "$output"
source_dir="$output/linux-$version"
curl --fail --location --proto '=https' --max-time 60 --output "$source_dir/.config" "https://raw.githubusercontent.com/firecracker-microvm/firecracker/v1.18.0/resources/guest_configs/microvm-kernel-ci-$architecture-6.18.config"
printf '%s  %s\n' "$config_hash" "$source_dir/.config" | sha256sum --check --status
cd "$source_dir"
for option in VIRTIO_PMEM LIBNVDIMM BLK_DEV_PMEM ND_CLAIM ND_BTT BTT ND_PFN NVDIMM_PFN NVDIMM_DAX DAX DEV_DAX DEV_DAX_PMEM DEV_DAX_KMEM FS_DAX FS_DAX_PMD ZONE_DEVICE DEVICE_MIGRATION EROFS_FS OVERLAY_FS EXT4_FS VSOCKETS VIRTIO_VSOCKETS CGROUPS CGROUP_PIDS MEMCG DEVTMPFS TMPFS PROC_FS SYSFS INET UNIX; do
  scripts/config --enable "$option"
done
if [[ "$architecture" == aarch64 ]]; then scripts/config --enable ARM64_PMEM; fi
scripts/config --disable DEVTMPFS_MOUNT
make -j8 olddefconfig
for option in VIRTIO_PMEM FS_DAX EROFS_FS OVERLAY_FS EXT4_FS VIRTIO_VSOCKETS CGROUP_PIDS DEVTMPFS; do
  rg --quiet "^CONFIG_${option}=y$" .config || { echo "Required kernel option missing: $option" >&2; exit 1; }
done
make -j8 "$target"
if [[ "$architecture" == x86_64 ]]; then cp vmlinux "$output/vmlinux"; else cp arch/arm64/boot/Image "$output/vmlinux"; fi
cp .config "$output/kernel.config"
sha256sum "$output/vmlinux" > "$output/kernel.sha256"
echo "Built $output/vmlinux"
