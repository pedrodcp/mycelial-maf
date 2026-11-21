# 43: Complete the remaining fencing capture

Type: task
Status: ready-for-agent
Blocked by: 31
Milestone: M5
Execution: Component complete in [PR #45](https://github.com/pedrodcp/mycelial-maf/pull/45).
Updated: 2026-11-21

**What to build:** Complete the finite missing `fencing` producer/guard matrix
below, retaining all finished ticket31 slices. Do not enable restored work.

## Remaining transition list

1. Define a versioned contract identifying which acquire/renew/fence/expiry lease mutations change recoverable authority, before implementing dependent behavior.
2. Capture the listed authority-changing lease and protected operator fencing/revision transitions; preserve old generations and stable transition identities.
3. Provide the producer-side activation/fencing hooks consumed by ticket49. Epoch enrollment, trusted baseline linkage and rollover are integrated there.

## Owning and dependent boundaries

**Owning source inventory:** `Coordinator.acquire` / `recovery_capture.acquire_captured`; coordinator lease renewal and expiry semantics in `renew/fence`; protected operator authority revisions/fencing; capture epoch enrollment and rollover. Worker generations belong to the related `session` scope.

**Dependent uses:** `Coordinator.fence`, `process_one`, `enqueue`, `dispatch_one`; worker/work/broker/planning operations which use the coordinator generation; source epoch/profile guards and restored old-claim invalidation.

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

## Comments

- 2026-11-17: Split from ticket31 by explicit user direction. Breakdown shown in chat before file creation. No implementation started; do not weaken existing guards or advertise scope coverage to close this ticket.
- 2026-11-21: GitHub confirms ticket 31 merged in PR #33 at `b76db03`. Claim ticket 43 from `develop` at `7fb1582`. Freeze the [fencing producer contract v1](../43-fencing-matrix.md).

## Answer

The coordinator preserves the original intent and lease clocks across retries.
Pending proof blocks renewal, queue changes and transport.
The worker guard checks the process and SQL deadlines independently.
The custodian retains each protected revision with signed intent and terminal proof.
It reserves capacity for existing terminals and new streams before publication.

The native checks pass with 524 tests and 798 explicit opt-in skips.
All 20 selected Linux cases pass across the cohort and focused retry.
Standards and Spec each report zero actionable findings.
The [validation record](../43-validation.md) maps all six exit criteria to
commands, fixture settings, results, original failures and skipped checks.
The [source inventory](../31-source-coverage.md#ticket-43-producer-inventory-2026-11-21)
records the producer boundaries. Restore quarantine stays in effect.
