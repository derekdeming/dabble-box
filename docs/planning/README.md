# dabbleBox plans and research

This directory brings the project’s original planning documents into the public repository alongside the implementation. The working documents were created during the December 7–8, 2026 planning session. This public archive was assembled after the first validated implementation and uses the implementation/evidence state at commit `91c8ad5`.

| Document | What it preserves |
| --- | --- |
| [Project brief](project-brief.md) | Product scope, self-hosted operating model, architectural requirements and original open questions |
| [Architecture research](research-notes.md) | Blog-to-mechanism mapping, upstream constraints, missing contracts, candidate designs and benchmark methodology |
| [Design references](design-references.md) | The requirements mapping and all eight original supplied diagram screenshots |
| [Host inventory and validation plan](host-inventory.md) | The technical conclusions of initial discovery, historical configuration limits and the subsequently measured Linux environment |
| [Funding plan](funding-plan.md) | The free-compute constraint, distinction between API credits and KVM capacity, and the validation route used |
| [Implementation plan and remaining work](implementation-plan.md) | A current milestone map reconciled against the implemented code and recorded evidence |

The brief, research and design-reference documents preserve the original planning perspective. Statements such as “proposed” or “no host verified” belong to that stage; they are not claims that implementation or Linux validation is still absent. The implementation plan links those questions to current decisions and remaining experiments.

The host and funding documents are public technical editions. Personal account identities, cloud project/cluster identifiers, private workstation paths, account balances, signup details and authenticated dashboard links were removed before publication. The original working Pages remain private. Repository links replace their private Page links, and the eight diagrams have local image paths so they render on GitHub.

## Current implementation documentation

- [Architecture and source-design mapping](../architecture.md)
- [Snapshot consistency and restore](../snapshots.md)
- [Security and trust boundaries](../security.md)
- [Linux setup and operations](../operations.md)
- [API v1 and CLI](../api.md)
- [Validation and production release gates](../validation.md)
- [Measured Linux baseline and raw results](../results/2026-12-08/README.md)
- [External references](../references.md)

The source article is linked rather than copied in full. Its screenshots are included as attributed reference material; see [the image notice](assets/NOTICE.md).
