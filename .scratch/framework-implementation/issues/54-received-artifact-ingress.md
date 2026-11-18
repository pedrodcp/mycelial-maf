# 54: Commit received artifacts as task-bound provider inputs

Type: task
Status: ready-for-agent
Blocked by: 26, 29
Milestone: M5
Execution: Not started.
Updated: 2026-11-18

**What to build:** A provider durably commits disclosed artifact bytes as a
received, task-bound object. Its jobs can later read the object. This produces
the durable-input receipt that `docs/toolchain/artifacts.md` leaves to the
target transport.

## Acceptance criteria

- [ ] The receiving transport verifies the exact length and SHA-256 named by the request's `artifactRef`, plus the original-authority disclosure decision, before committing. Integrity checks follow the existing artifact store: staging, fsync, rename, manifest. A mismatch, oversize input or missing authority commits nothing.
- [ ] Received objects are distinct from original uploads. Provenance records `{originRefs, discloserAgentId, request/task identity, deleteBy}` from the original authority's terms. Peers cannot assert original ownership or choose retention.
- [ ] The object is readable only by the bound task's jobs. It expires at the task deadline (`completeBy`), never beyond the original retention, and ticket 29 cleanup removes it.
- [ ] The commit acknowledgement is the durable-input receipt. It stays distinct from acceptance and execution. A duplicate or retried delivery of the same identity is idempotent; changed bytes conflict.
- [ ] Bytes count against the agent's artifact quota and transfer slots. Disk/SQL faults and restart leave no readable partial object and retain uncertain reservations.
- [ ] Verify meaningful denial, fault and restart cases. Record exact commands, configuration and results without claiming later gates.

## Design basis

- [Worker artifact-input proposal](../33-artifact-input-proposal.md), approved by the user on 2026-11-18.
- [Bounded artifact streaming](26-bounded-artifact-streaming.md) and [retention](29-retention-and-cleanup.md).

## Comments

- 2026-11-18: Created at the user's direction to unblock ticket 33 (proposal decisions 1–4).
