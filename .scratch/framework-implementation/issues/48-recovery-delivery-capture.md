# 48: Complete delivery recovery capture

Type: task
Status: done
Blocked by: 31
Milestone: M5
PR: [#52](https://github.com/pedrodcp/mycelial-maf/pull/52)
Updated: 2026-11-23

**What to build:** Complete the finite missing `delivery` producer/guard matrix
below, retaining all finished ticket31 slices. Do not enable restored work.

## Remaining transition list

1. DeliveryStore._receive receipt/deduplication and inbox queue/publisher charges.
2. Coordinator.process_one, enqueue and dispatch_one inbox/outbox claims, send intent and observed delivery; requester/disclosure delivery-specific outcomes.
3. Pre-loss accepted receipts, spent delivery identities and pending/ambiguous sends. Missing receipt never proves non-delivery; coordinate accounting deltas with ticket44.

## Owning and dependent boundaries

**Owning source inventory:** `DeliveryStore._receive` event/message deduplication, receipt and queue charge; `Coordinator.process_one`, `enqueue`, `dispatch_one` inbox/outbox claim, intent and observed delivery; requester/disclosure delivery-specific claims and acknowledged outcomes.

**Dependent uses:** Inbox processing; coordinator claim/send/retry; exact receipt/dedup checks; requester `_send` and disclosure dispatch with current policy, identity, membership and content authority.

Inventory frozen at the 2026-11-17 redirect (pre-rebase validated source
`eb8d49e`; source inventory SHA-256 `d5747c9db55b82fb405df8065ccdd1e4f272140513ce7de95814a22630c991e5`). The existing implemented
subset is retained in ticket31 and is not work to redo. Epoch qualification and
latest-state/live joins are owned by [49](49-recovery-epoch-linkage-and-reconciliation.md).

## Finite exit criteria

- [x] Freeze an enumerated transition/owning-method matrix for the remaining list above, distinguishing finished ticket31 evidence from missing paths. Complete every entry in that matrix; later new behavior requires a separate issue rather than an open-ended exit condition.
- [x] Implement closed typed, bounded capture at those owners: independently durable intent before mutation, atomic owning SQL/immutable relay, and terminal publication before acknowledgement or dependent fresh use. Mandatory denial/expiry still occurs during custody outage with pending proof explicit.
- [ ] (Deferred to [63](63-delivery-installed-fault-proofs.md)) Verify each entry through its public API/SDK/CLI or documented installed compatibility seam: normal behavior, unavailable custody, interrupted SQL/publication, exact retry/restart, concurrent conflicting use and source-loss evidence. Preserve original identities/clocks/limits and unknown outcomes.
- [x] Verify private payload/configuration bodies, credentials and arbitrary explanations never enter control journals; enforce authentication, authorization, least privilege and storage/time/frame limits.
- [x] Run formatting, lint, static type, contract and affected behavioral checks locally; record exact commands/configuration/results, failures, durations and skipped checks. Obtain Standards/Spec review and update the source inventory with links to evidence.
- [x] Leave restored work quarantined. This producer transition matrix grants no signed epoch/scope completeness by itself; ticket49 qualifies linkage and ticket50 owns positive re-enablement.

## Verification scope

Contributes only its named capture slice of A55, A77 and A82. Passing this ticket
must not declare those acceptance IDs or later topology/workload/release gates
passed. Existing source specification requirements remain authoritative.

## Design basis

- [Conservative ticket31](31-quarantined-control-restore.md).
- [Frozen source inventory](../31-source-coverage.md).
- [Recovery design and historical implementation notes](../31-design.md).
- [Approved specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Traceability](../../framework/traceability.json).
- [Independent recovery evidence ADR](../../../docs/adr/0002-independent-recovery-evidence.md).

## Answer

Merged in PR #52. Every delivery matrix row (V1–V5, P1–P4, D1–D5, Q1–Q5,
X1–X5) is captured at its owner under decisions 1–44, and every row has unit
proofs. The installed PostgreSQL/Keycloak cases pass for receive, coordinator,
ingest and requester ([validation record](../48-validation.md)). The proofs
that are still unit only move to ticket
[63](63-delivery-installed-fault-proofs.md). Relay storage reclaim is ticket
[62](62-capture-relay-storage-reclaim.md). Restored work stays quarantined.

## Comments

- 2026-11-17: Split from ticket31 by explicit user direction. Breakdown shown in chat before file creation. No implementation started; do not weaken existing guards or advertise scope coverage to close this ticket.
- 2026-11-23: Phase A froze the remaining matrix in [48-delivery-matrix.md](../48-delivery-matrix.md) on branch `claude/48-delivery-capture` from develop `de6d05a`: V1–V5 (inbox receipts and receipt guards), P1–P4 (inbox processing), D1–D5 (coordinator outbox claim and send), Q1–Q5 (requester and disclosure send guards) and X1–X5 (pre-enrollment adoption, spent identities, ambiguous sends, missing receipts), with the ticket 44 queue/quota coordination and decisions 1–17 recorded per the user's direction. O-1 (resending a claimed but unsent request) stays open because it would relax an existing guard. No product code changed.
- 2026-11-23: Implemented on branch `claude/48-delivery-capture`
  ([PR #52](https://github.com/pedrodcp/mycelial-maf/pull/52)), per the
  [matrix](../48-delivery-matrix.md). WP0 added the typed records,
  `DeliveryCapture`, the X1 adoption sweep, custodian and reader
  registration, migration v0081, backup `control-v81` and operator grants.
  WP1 captured inbox receipts and deduplication (V1–V5), WP2 the coordinator
  processing, enqueue, claim and send (P1, D1–D5, X3), WP3 event ingest and
  expiry (P2–P4), and WP4 tested the requester and disclosure send guards
  (Q1–Q5, X4, X5) without editing their owners. Decision 18 (the user's
  answer to O-1: no resend of a claimed but unsent request) and decisions
  19–43 are recorded in the matrix. The [code review](../reviews/48-code-review.md)
  found R-1 to R-4; R-1 to R-3 are fixed in code with tests (decisions 39–41)
  and R-4 is recorded as a bound (decision 42) and split to
  [issue 62](62-capture-relay-storage-reclaim.md). The
  [Standards/Spec review](../reviews/48-standards-spec-review.md) found S-1
  to S-8: S-2 is recorded as a known risk under decision 43 (issue 62, or a
  per-publisher bound, must be resolved before tickets 37, 38 and 39 can
  pass), S-3 to S-6 and S-8 are resolved, and S-1 and the S-7 docstring are
  owned by the installed-validation step. Exit criteria 2, 4 and 6 are met;
  3 and 5 stay open until the installed [validation record](../48-validation.md)
  lands. Status stays `ready-for-agent` until merge.
- 2026-11-23: Installed validation recorded in [48-validation.md](../48-validation.md) on image `sha256:de93d10b…`. Installed finding D-1 is resolved by matrix decision 44 (no `src` change; ticket 49 comment added). Exit criterion 5 is met: the checks, the Standards/Spec review and the source inventory links are recorded. Exit criterion 3 stays open: these proofs are unit only, because no installed fault seam or fixture exists for them: V1 peer event and concurrent last-publisher slot, V2 lost 202 reply, V3 `task.cancel` during an outage, the after-gap receipt of decision 20, X1 restart mid-sweep, Q2 deletion report, Q3/Q4 lost stop-send reply and X4 restore. These remaining failures are not caused by ticket 48: approved-action ×3 (a ticket 41 harness gap that also fails on the ticket 47 image), `test_work_postgres.py` ×7 (15 s acceptance windows on this host) and the delivery owner-event case (no native credential store in the container). The installed runs used Docker in the cloud session container, not the `mycelial-qualification` Lima VM.
- 2026-11-23: Closed as `done` by the user's choice after PR #52. Exit criterion 3 is deferred to ticket [63](63-delivery-installed-fault-proofs.md).
