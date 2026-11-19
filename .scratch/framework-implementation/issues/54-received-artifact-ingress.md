# 54: Commit received artifacts as task-bound provider inputs

Type: task
Status: ready-for-agent
Blocked by: 26, 29
Milestone: M5
Execution: Implemented and component-validated; real-service authority/task integration verified at ticket 55's installed seam. Full application transport remains ticket 33.
Updated: 2026-11-19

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

2026-11-19 follow-up: ticket 55's real Keycloak/work/disclosure harness now
exercises the installed receiving seam with actual `DisclosureRecipient` claims
and `WorkStore.continuation`, followed by full worker dispatch and lifecycle
checks. See the [55 evidence](../evidence/55/README.md). This closes the original
authority-integration gap at that seam; multi-owner application transport and
later qualification remain separate. The original component evidence below
retains its explicit doubles and limitations.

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
  **27 passed** against TLS PostgreSQL 17.11 (pinned image, local Docker on
  WSL2) with a real private volume. Covered:
  - commit and receipt; idempotent retry and restart after commit;
  - six unbound-offer and four missing-authority denials, each with no byte
    read and no quota change;
  - changed, oversize and truncated bytes, then a correct redelivery that keeps
    the first collection clock;
  - authority revoked and cancellation committed mid-transfer;
  - a crash mid-transfer with no cleanup: the reservation is retained, nothing
    is readable, redelivery is busy, then `reconcile` reclaims it after the
    fixed deadline and redelivery succeeds;
  - original `deleteBy` earlier than the task deadline, and expiry at the task
    deadline followed by `ArtifactCleanup` removal;
  - task-only reads with per-chunk authority, and owner-read refusal;
  - transfer-slot exhaustion (`artifact_capacity`) and release;
  - concurrent same-identity delivery (`artifact_busy`);
  - fail-closed recovery profile, and the storage-lock regression.
- `pytest tests/test_received_artifacts.py`: 4 passed (identity derivation,
  bounded input walk).
- The online claim and the live task check are explicit test doubles at their
  installed seams. Production uses `DisclosureRecipient.claim` (which binds
  `deleteBy` to the original-authority decision) and `WorkStore.continuation`.
  Both have their own real-service qualification. An end-to-end run with real
  Keycloak and the service image was not run here.
- **Changed bytes** for an already-committed identity cannot reach storage. The
  task's retained input pins the digest, so a different digest is refused as
  `received_input_unbound`, and different bytes under the same digest fail
  `artifact_digest_mismatch`. The `conflict` branch remains as a defensive check
  for a foreign occupant of the derived ID.
- A SQL fault during the final cleanup is not injected. That path reuses
  `ArtifactStore._finish`, which keeps the reservation on uncertainty (ticket
  26). A cleanup fault after a durable commit no longer turns the committed
  receipt into an error.

### Review outcome

Fixed:
- share-lock on the task row against a concurrent cancellation;
- retries keep the first collection clock and never extend the deadline;
- a retry charges any payload metadata growth;
- a committed receipt survives a cleanup fault;
- explicit post-fsync deadline recheck;
- missing accepted terms fail closed;
- named-column inserts, a shared conflict check, and `_reserve` split.

Accepted or deferred:
- The module uses `ArtifactStore` private helpers. A public staged-ingress
  API on `ArtifactStore`, shared with `put`, is a worthwhile follow-up refactor.
- Decision 2's per-agent input budget (`concurrentTransfers × 64 MiB`) is
  staging, so it belongs to ticket 55. This ticket uses the existing
  `agent_bytes` quota and transfer slots. Production wiring should pass the
  contract's `maxInputBytes` as `max_bytes`.
- Under a recovery journal profile, receiving fails closed
  (`received_capture_unavailable`). Journal capture of received files is not
  designed yet.

### Acceptance mapping (partial slices only)

| ID | Evidence | Remaining |
| --- | --- | --- |
| A19 | denial, fault, crash/reconcile, expiry/cleanup and task-only read tests above | real multi-owner transport (55, 33), hostile input (37) |

No whole acceptance ID or later gate is claimed.
