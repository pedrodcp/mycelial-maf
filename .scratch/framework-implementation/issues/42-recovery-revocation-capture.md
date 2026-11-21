# 42: Complete the remaining revocation capture

Type: task
Status: ready-for-agent
Blocked by: 31
Milestone: M5
Execution: Implemented and component-verified on PR #44. Pending integration.
Updated: 2026-11-21

**What to build:** Complete the finite missing `revocation` producer/guard matrix
below, retaining all finished ticket31 slices. Do not enable restored work.

## Remaining transition list

1. AuthorityStore.observe, record_conflict and receive_event; LiveAuthority.unavailable and authenticated observations that block or restore local authority.
2. Local blocked/conflict floors and policy/authority dependencies that invalidate grants; first membership-change capture alone is insufficient.
3. Guard all listed dependent identity/membership uses against unpublished changes. Pre-enrollment history is joined by ticket49, never invented here.

## Owning and dependent boundaries

**Owning source inventory:** `operator.revoke_identity`; `NetworkStore.manage` membership lifecycle; `AuthorityStore.observe`, `record_conflict`, `receive_event`; `LiveAuthority.unavailable` and authenticated live observation that can block or restore an observation. Policy/authority changes that invalidate dependent grants must retain their revision dependencies.

**Dependent uses:** `ControlStore.assert_trust/assert_identity_current/authorize`; `LiveAuthority.verify/assert_current`; current policy/approval/owner checks at claims, sends, launches and disclosure.

Inventory frozen at the 2026-11-17 redirect (pre-rebase validated source
`eb8d49e`; source inventory SHA-256 `d5747c9db55b82fb405df8065ccdd1e4f272140513ce7de95814a22630c991e5`). The existing implemented
subset is retained in ticket31 and is not work to redo. Epoch qualification and
latest-state/live joins are owned by [49](49-recovery-epoch-linkage-and-reconciliation.md).

## Finite exit criteria

- [x] Freeze an enumerated transition/owning-method matrix for the remaining list above, distinguishing finished ticket31 evidence from missing paths. Complete every entry in that matrix; later new behavior requires a separate issue rather than an open-ended exit condition.
- [x] Implement closed typed, bounded capture at those owners: independently durable intent before mutation, atomic owning SQL/immutable relay, and terminal publication before acknowledgement or dependent fresh use. Mandatory denial/expiry still occurs during custody outage with pending proof explicit.
- [x] Verify each entry through its public API/SDK/CLI or documented installed compatibility seam: normal behavior, unavailable custody, interrupted SQL/publication, exact retry/restart, concurrent conflicting use and source-loss evidence. Preserve original identities/clocks/limits and unknown outcomes.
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

The agent captures authenticated events, conflict floors, live observations
and outage denials. Policy and limits changes retain their exact activation
dependencies. Signed terminal receipts gate acknowledgement and fresh use.

Known denials hold current permits during custody I/O. Local denial continues
during a custody failure. A pending or expired hold preserves its restrictive
floor and exposes missing proof.
The owner confirms the existing operator intent-before-denial behavior.

The [transition matrix](../42-revocation-matrix.md) and
[validation record](../42-validation.md) describe the installed seams,
commands, results, review corrections and remaining qualification.
The original Linux cohort passes five cases. The native suite passes
524 cases with 789 explicit skips. The follow-up passes 31 native cases and
three Linux cases with capture enabled. In those cases, pending proof blocks
allocation claim, outbound send, worker launch and disclosure. Publication
allows the same eligible use.

## Comments

- 2026-11-17: Split from ticket31 by explicit user direction. Breakdown shown in chat before file creation. No implementation started; do not weaken existing guards or advertise scope coverage to close this ticket.
- 2026-11-21: Start from merged ticket 41 at `6e67946`. Use the
  [transition matrix](../42-revocation-matrix.md) to track scope and verification.
