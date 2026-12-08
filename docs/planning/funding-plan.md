# Free-compute and cloud-credit plan

Public project edition of the cloud-credit investigation from December 7–8, 2026. Account identities, balances, billing history, signup details and authenticated account links are intentionally kept in the private working notes.

## Constraint and decision

The session’s funding constraint was free credits or free compute. Google Cloud, AWS, Azure and other providers were considered; no specific provider was required. A promotional balance by itself would not establish a usable host for Firecracker.

The investigation distinguished three kinds of resources:

| Resource | Relationship to dabbleBox |
| --- | --- |
| Model/API credits | Can fund an agent workload or related service, but do not provide a Linux/KVM host |
| Managed/serverless compute credits | May run code, but do not establish access to `/dev/kvm`, userfaultfd, ublk, FUSE, cgroups or a reflink filesystem |
| Compatible Linux host capacity | Can validate the sandbox runtime when the required kernel features, privileges, storage and compatibility contract are actually available |

Existing API/hosted-compute balances were investigated privately. A new provider signup was prepared but not completed, and no new award was treated as confirmed project funding. The user then directed implementation to continue without that verification step. The public implementation therefore does not depend on a pending application, a presumed credit balance or a newly provisioned paid host.

## Route used for the first implementation

The public repository uses standard GitHub-hosted Linux runners for compilation and real microVM validation. GitHub documents [standard runner compute for public repositories as free](https://docs.github.com/en/billing/concepts/product-billing/github-actions). The [successful baseline](../results/2026-12-08/README.md) records the actual kernel/device checks and VM behavior.

The workflow:

- checks KVM, userfaultfd, ublk, FUSE and cgroup availability before expensive build work;
- builds the pinned VMM/kernel/image tooling and runs on a newly created validation filesystem;
- uses an explicitly configured local durable store, so the experiment needs no cloud-storage account;
- keeps evidence in job logs and uses the included repository build-cache allowance;
- creates ephemeral validation capacity, not a persistent sandbox service.

No provider credit award is implied by a passing CI run. This approach supplies a free validation path while persistent fleet funding remains a separate decision.

## Criteria for a later host or credit program

Before using a provider-backed host, verify privately:

1. The actual credit award or free allowance, its expiration and its restrictions. Application submission and eligibility are not the same as an awarded balance.
2. Whether the exact instance/host supports the Linux kernel interfaces and privileges needed by this implementation. A credit program does not guarantee KVM or nested virtualization.
3. Storage, network and object-store costs in addition to VM compute, including any services outside the covered allowance.
4. Resource quotas, explicit spending limits and cleanup behavior for the planned experiment.
5. Whether two compatible hosts can be obtained for the next distributed validation stage.

Program terms and account eligibility change. This archive preserves the decision process rather than publishing a current list of promotional offers or account balances. The immediate implementation remains runnable through the [self-hosted setup guide](../operations.md), and larger validation work remains scoped in [the implementation plan](implementation-plan.md).
