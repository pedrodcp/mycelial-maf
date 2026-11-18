# 54: Commit received artifacts as task-bound provider inputs

Type: task
Status: ready-for-agent
Blocked by: 26, 29
Milestone: M5
Execution: Implemented and component-validated against real PostgreSQL (see Answer); real-service authority integration pending.
Updated: 2026-11-18

**What to build:** A provider durably commits disclosed artifact bytes as a
received, task-bound object. Its jobs can later read the object. This produces
the durable-input receipt that `docs/toolchain/artifacts.md` leaves to the
target transport.

## Acceptance criteria

- [x] The receiving transport verifies the exact length and SHA-256 named by the request's `artifactRef`, plus the original-authority disclosure decision, before committing. Integrity checks follow the existing artifact store: staging, fsync, rename, manifest. A mismatch, oversize input or missing authority commits nothing.
- [x] Received objects are distinct from original uploads. Provenance records `{originRefs, discloserAgentId, request/task identity, deleteBy}` from the original authority's terms. Peers cannot assert original ownership or choose retention.
- [x] The object is readable only by the bound task's jobs. It expires at the task deadline (`completeBy`), never beyond the original retention, and ticket 29 cleanup removes it.
- [x] The commit acknowledgement is the durable-input receipt. It stays distinct from acceptance and execution. A duplicate or retried delivery of the same identity is idempotent; changed bytes conflict.
- [x] Bytes count against the agent's artifact quota and transfer slots. Disk/SQL faults and restart leave no readable partial object and retain uncertain reservations.
- [x] Verify meaningful denial, fault and restart cases. Record exact commands, configuration and results without claiming later gates.

## Design basis

- [Worker artifact-input proposal](../33-artifact-input-proposal.md), approved by the user on 2026-11-18.
- [Bounded artifact streaming](26-bounded-artifact-streaming.md) and [retention](29-retention-and-cleanup.md).

## Comments

- 2026-11-18: Created at the user's direction to unblock ticket 33 (proposal decisions 1–4).
- 2026-11-18: Claimed and implemented on `claude/54-received-artifact-ingress` (stacked on PR #35's branch, which holds this ticket).

## Answer

`ReceivedArtifacts` in `src/mycelial/services/received_artifacts.py`
([guide](../../../docs/toolchain/artifacts.md#received-task-inputs)).

- **Binding.** The offer must address this agent and an open accepted task.
  The sender must be the task's requester, the context must equal the accepted
  terms, and the task's retained input must name the exact
  `{ownerAgentId, artifactId, sha256}` that also appears among the offer's
  `originRefs`. The installed task authority (`WorkStore.continuation`) must
  pass. Every original authority is claimed online before any byte is read.
- **Storage.** There is no migration. Received objects reuse
  `control/payload.artifacts` and `origin_contents`, with a derived local ID, a
  `received` marker, remote `originRefs` plus a local custody reference, the
  `input` class and false onward-disclosure consent. The full bound is reserved,
  then settled to the actual size at commit.
- **Lifetime.** The object expires at the task `completeBy`, capped by the
  original `deleteBy` and the input-class bound. Ticket 29 cleanup removes it.
- **Reads.** Owner reads are refused. `open_for_task` rechecks the task binding
  and authority on every chunk.
- **Design fix found while testing.** The guarded sender retention (which does
  online checks) is now read *before* the shared storage lock, so remote I/O
  never runs under it. A regression test covers this.

### Verification

- `MYCELIAL_RECEIVED_INTEGRATION=1 pytest tests/integration/test_received_artifacts_postgres.py`:
  **22 passed** against TLS PostgreSQL 17.11 (pinned image, local Docker on
  WSL2) with a real private volume. It covers:
  - commit and receipt, idempotent retry and restart;
  - six unbound-offer denials and four missing-authority denials, each with no
    byte read and no quota change;
  - changed, oversize and truncated bytes followed by a correct redelivery;
  - task revocation mid-transfer;
  - task-only reads with per-chunk authority, and owner-read refusal;
  - concurrent same-identity delivery (`artifact_busy`);
  - expiry at the task deadline followed by cleanup;
  - fail-closed recovery profile;
  - the storage-lock regression.
- `pytest tests/test_received_artifacts.py`: 4 passed (identity derivation,
  bounded input walk).
- The online claim and live task check are explicit test doubles at their
  installed seams. Production uses `DisclosureRecipient.claim` and
  `WorkStore.continuation`, which have their own real-service qualification.
  An end-to-end run with real Keycloak and the service image was not run here.
- The "uncertain SQL fault retains reservation" case reuses
  `ArtifactStore._finish` and `reconcile` from ticket 26. It is not separately
  re-tested in this module.

### Acceptance mapping (partial slices only)

| ID | Evidence | Remaining |
| --- | --- | --- |
| A19 | denial, fault, expiry/cleanup and task-only read tests above | real multi-owner transport (55, 33), hostile input (37) |

No whole acceptance ID or later gate is claimed.
