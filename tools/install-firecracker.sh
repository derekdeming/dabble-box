#!/usr/bin/env bash
set -euo pipefail
[[ $(uname -s) == Linux ]] || { echo 'Firecracker requires Linux.' >&2; exit 1; }
[[ $# == 1 ]] || { echo 'usage: tools/install-firecracker.sh NEW_OUTPUT_DIRECTORY' >&2; exit 1; }
output=$(realpath -m "$1")
[[ ! -e "$output" ]] || { echo 'Output directory already exists.' >&2; exit 1; }
mkdir -p "$output"
architecture=$(uname -m)
case "$architecture" in
  x86_64) digest=1ac8eec866dd5eea14efecf6323e22b23eea24054545338a5b34bc5bca6623cd ;;
  aarch64) digest=2a6130ff0338901ff9d7fbd73ce046c6b1c6123889dc84a34d678aa53bd0c0c2 ;;
  *) echo 'Unsupported architecture.' >&2; exit 1 ;;
esac
curl --fail --location --proto '=https' --max-time 300 --output "$output/release.tgz" "https://github.com/firecracker-microvm/firecracker/releases/download/v1.18.0/firecracker-v1.18.0-$architecture.tgz"
printf '%s  %s\n' "$digest" "$output/release.tgz" | sha256sum --check --status
tar --extract --gzip --file "$output/release.tgz" --directory "$output"
install -m755 "$output/release-v1.18.0-$architecture/firecracker-v1.18.0-$architecture" "$output/firecracker"
install -m755 "$output/release-v1.18.0-$architecture/jailer-v1.18.0-$architecture" "$output/jailer"
"$output/firecracker" --version
"$output/jailer" --version
