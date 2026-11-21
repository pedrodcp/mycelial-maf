# 45: Complete the remaining action capture

Type: task
Status: ready-for-agent
Blocked by: 31
Milestone: M5
Execution: [PR #47](https://github.com/pedrodcp/mycelial-maf/pull/47) targets `develop` at `5b6e2b7`.
Updated: 2026-11-21

**What to build:** Complete the finite missing `action` producer/guard matrix
below, retaining all finished ticket31 slices. Do not enable restored work.

## Remaining transition list

1. Original action/approval proposal, grant, revoke/expiry and other changes beyond finished atomic claim/consumption capture.
2. Unclaimed and legacy outcome paths, disclosure actions and their exact policy/owner/binding dependencies.
3. Capture authoritative business-effect observations and retain unknown effects. HTTP status, timeout or missing payload is not proof of effect absence; never resend a spent uncertain claim.

## Owning and dependent boundaries

**Owning source inventory:** `ApprovalStore.propose/change/consume`; `ProtectedBroker.execute/_dispatch/_finish`; disclosure prepare/claim/dispatch and single-use consumption; `ExecutionRecovery.reconcile_action` and durable action decisions. Approval consumption and its claim must remain one atomic capsule.

**Dependent uses:** `ApprovalStore.ready/assert_consumed`; broker `_guard/_before_send` immediately before HTTPS; disclosure `_guard/dispatch`; continuation's complete action-ledger validation.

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
- 2026-11-21: Verified that ticket 31 merged and that no feature pull request exists. Freeze the [action transition matrix](../45-action-matrix.md).

## Answer

The [action matrix](../45-action-matrix.md) binds each transition to its owner
and installed check. Pending positive proof prevents fresh use or dispatch.
Publication admits the same eligible operation. An uncertain spent claim
prevents another dispatch. Mandatory expiry and restrictions commit during
custody outage. Original consent withdrawal closes a disclosure before any
private history read.

Native quality passes with 525 tests and 832 opt-in skips at `87266fd`.
Twenty selected Linux cases pass across the pinned runs. Eight use the final
package. They verify the named checks for matrix entries A1 through A8.
The held claim tests concurrent policy change. The approval case tests actual
source-volume loss. The [validation record](../45-validation.md) records the
installed results and limits. [Standards and Spec](../reviews/45-code-review.md)
pass the final fixture at `87266fd`.

Restore enforces quarantine. Ticket 49 owns epoch and scope linkage.
Ticket 50 owns fresh authority after restore.
