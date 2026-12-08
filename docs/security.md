# Security and trust boundaries

dabbleBox is an implementation preview. It has not received an independent security audit, an adversarial guest-kernel escape assessment or fleet-scale failure testing. The intended boundary is hardware-assisted virtualization plus the Firecracker jailer; no claim of perfect isolation follows from using those components.

## Trusted components

The host administrator, control plane, host daemon, storage root key, guest management agent, kernel image and image-building inputs are trusted. The workload command and its descendants are untrusted. The API token grants administrative access across tenants in an installation. Tenant identifiers scope encryption and sharing; they are not a substitute for user authentication or per-tenant authorization. End-user RBAC and delegated tenant credentials are not implemented.

The Firecracker process gets a dedicated UID/GID, cgroup CPU/memory/process limits, the upstream jailer’s mount namespace and seccomp policy, and a private host network namespace. Each sandbox has its own guest kernel. Workload commands run with a non-root guest UID, no supplementary groups and `no_new_privs`. Per-command cgroups let the agent kill descendants when a command times out, disconnects or finishes. The agent lives outside the workload freeze group.

## Networking

No guest NIC is configured. The guest has loopback for its proxy and local services. Control traffic travels over vsock, whose guest server accepts the host CID only. The guest HTTP proxy asks the host proxy for an allowed destination.

Egress is empty by default. Rules specify an exact lowercase DNS name and explicit ports. The host resolves once, rejects non-public addresses, and connects to the exact validated IP. Private ranges, link-local metadata addresses, loopback and IPv6 transition ranges are excluded. There is no wildcard policy or arbitrary guest-selected proxy bypass. Opening an allowlisted HTTPS tunnel still allows the protocol carried in that tunnel; this is a destination policy, not a content inspector.

Public service listeners require TLS. The local example binds HTTP to loopback. Tokens live in private files and are compared in constant time. The HTTP server bounds connections, TLS handshakes, headers, body size, concurrent requests and request duration. TLS certificate trust must be configured through the system trust store; the client has no certificate-verification bypass.

## Storage

The root key derives independent tenant keys. Encrypted chunk authentication and length checks happen before data is accepted. Snapshot identities and tenant identities are bound into authenticated publication records. Peer caches are authenticated and return cached data only. Missing data is never replaced with zeroes.

Host RAM and host-owned active/captured VM disks contain plaintext. Encrypt the host filesystem if the threat model includes physical media disclosure. The local-directory backend is an explicit development/storage choice, not an automatic substitute for unavailable S3. Losing the root key loses access to existing snapshots; backup and access controls for that key are operational requirements.

Immutable pmem pages and memory-file pages are shared only within a tenant-scoped artifact identity. Shared physical pages can expose timing side channels between workloads that share them. Firecracker’s [pmem documentation](https://github.com/firecracker-microvm/firecracker/blob/v1.18.0/docs/pmem.md#security) explicitly identifies this tradeoff. Assign mutually distrustful principals to separate tenant identities and evaluate whether page sharing is acceptable for the deployment.

## Clone semantics

The host gates proxy traffic and the guest gates requests during restore. Fresh kernel entropy is installed before admission, but arbitrary application secrets, user-space PRNG state and external leases are not automatically rewritten. The [service cloning contract](snapshots.md#restore-gate) is part of the image’s trusted configuration. Do not label an arbitrary long-running service clone-safe because its process resumed successfully.

## Operational limits

The supplied local configuration is for a dedicated Linux validation host and uses root-owned state. The host service needs privileged device, mount and cgroup operations. A separated deployment should run the control plane with its own service user, private state directory and credentials, and place only the host agent on privileged execution machines. Review the example service units against the actual paths and ownership in that deployment.

Host restarts kill uncertain VMs instead of attempting an unproven process-adoption path. Unconfirmed cleanup retains capacity. Host-directory generation history is never silently reset. There are no hidden container fallbacks, relaxed TLS modes, unauthenticated peers or permissive egress modes.
