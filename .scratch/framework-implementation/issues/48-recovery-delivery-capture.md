# 48: Complete delivery recovery capture

Type: task
Status: ready-for-agent
Blocked by: 31
Milestone: M5
Execution: Phase A matrix frozen.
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
- [ ] Implement closed typed, bounded capture at those owners: independently durable intent before mutation, atomic owning SQL/immutable relay, and terminal publication before acknowledgement or dependent fresh use. Mandatory denial/expiry still occurs during custody outage with pending proof explicit.
- [ ] Verify each entry through its public API/SDK/CLI or documented installed compatibility seam: normal behavior, unavailable custody, interrupted SQL/publication, exact retry/restart, concurrent conflicting use and source-loss evidence. Preserve original identities/clocks/limits and unknown outcomes.
- [ ] Verify private payload/configuration bodies, credentials and arbitrary explanations never enter control journals; enforce authentication, authorization, least privilege and storage/time/frame limits.
- [ ] Run formatting, lint, static type, contract and affected behavioral checks locally; record exact commands/configuration/results, failures, durations and skipped checks. Obtain Standards/Spec review and update the source inventory with links to evidence.
- [ ] Leave restored work quarantined. This producer transition matrix grants no signed epoch/scope completeness by itself; ticket49 qualifies linkage and ticket50 owns positive re-enablement.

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

## Comments

- 2026-11-17: Split from ticket31 by explicit user direction. Breakdown shown in chat before file creation. No implementation started; do not weaken existing guards or advertise scope coverage to close this ticket.
- 2026-11-23: Phase A froze the remaining matrix in [48-delivery-matrix.md](../48-delivery-matrix.md) on branch `claude/48-delivery-capture` from develop `de6d05a`: V1–V5 (inbox receipts and receipt guards), P1–P4 (inbox processing), D1–D5 (coordinator outbox claim and send), Q1–Q5 (requester and disclosure send guards) and X1–X5 (pre-enrollment adoption, spent identities, ambiguous sends, missing receipts), with the ticket 44 queue/quota coordination and decisions 1–17 recorded per the user's direction. O-1 (resending a claimed but unsent request) stays open because it would relax an existing guard. No product code changed.
