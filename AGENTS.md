# dabbleBox engineering

Build a self-hosted Firecracker sandbox system in small Rust crates. Keep domain types and scheduling independent of HTTP, Linux devices, and storage adapters. Read the owning implementation and its callers before editing.

Use ordinary readable names, explicit structs and enums, typed identifiers, bounded work, and supervised processes. Reject invalid input before mutation. Missing or corrupt content must never become zero-filled data. Never add an automatic substitute for a failed runtime, storage dependency, or unsupported layout.

Keep snapshot files immutable while referenced. Publish snapshot data before its authenticated manifest and READY marker. Preserve private guest writes and tenant-scoped sharing. Gate restored workloads before allowing commands or proxy access.

Public HTTP and guest protocols use version 1. Stored manifests and host records are versioned. Persistent format changes, destructive operations, and history rewrites require explicit approval.

Run focused tests for changed components and adjacent contracts, not an unrestricted backend suite. Run rustfmt and Clippy on touched crates. Docker builds and Docker tests require exactly eight workers; native validation uses explicitly bounded workers. Portable tests are not Linux/KVM, isolation, throughput, or production evidence.

Use `ddeming/<feature>` branches. Refer to pull requests by descriptive titles and links. Document assumptions, measured results, and remaining hardware validation.
