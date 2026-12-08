# dabbleBox

A self-hosted sandbox platform built on Firecracker. The implementation combines tenant-scoped verified chunks, immutable layered images, copy-on-write forks, lazy memory and disk loading, and placement based on cached data and host load.

The platform is under active implementation. Portable contract tests run on macOS; the Linux adapters require Linux/KVM, userfaultfd, ublk, FUSE, cgroup v2, and a filesystem that supports reflinks. Build success does not establish isolation or the latency and fleet capacity reported by other systems.

The architectural reference is [Core Automation’s Some Assembly Required](https://www.coreauto.com/some-assembly-required), with storage background from [On-demand Container Loading in AWS Lambda](https://www.usenix.org/conference/atc23/presentation/brooker). dabbleBox is an independent implementation. The original diagrams and benchmark results are not dabbleBox measurements.

## Development

Rust 1.92 is pinned in `rust-toolchain.toml`. Use focused validation:

```sh
cargo test -p dabblebox-core --test contracts
cargo test -p dabblebox-storage --test integrity
cargo test -p dabblebox-runtime --test io
```

The host runtime is Linux-only. The control-plane and client contracts are ordinary Rust, without a simulated VM implementation or runtime fallback.
