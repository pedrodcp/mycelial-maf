# 44: Complete the remaining accounting capture

Type: task
Status: done
Blocked by: 31
Milestone: M5
PR: [#46](https://github.com/pedrodcp/mycelial-maf/pull/46)
Updated: 2026-12-29

**What to build:** Complete the finite missing `accounting` producer/guard matrix
below, retaining all finished ticket31 slices. Do not enable restored work.

## Remaining transition list

1. Inherited allocations and numeric limits beyond the finished root issuance/claim/observation families.
2. Remaining goal submit/change/save/advance/expiry/renewal and planning begin/activate/prepare-step/abandon-step revision/allowance mutations.
3. Task admission/capacity/return reservations and remaining storage/publisher charges, with shared-SQL ownership coordinated with tickets45–48.
4. Keep cumulative usage, spent IDs and all unknown reservations; absence and payload loss never reset or refund counters.

## Owning and dependent boundaries

**Owning source inventory:** `AllocationStore.allocate`, `claim`, `_close_elapsed`, `observe_acceptance`, `reconcile`; `GoalStore.submit/change/save/advance/expire_due` and allowance renewal; `PlanningStore.begin/activate/prepare_step/abandon_step` and revision attempts; admission, scheduling, worker running/return reservations; `store.charge/charge_publisher` through each owning transaction.

**Dependent uses:** Allocation `_scope` and returned allocation/claim reads; request admission; planning/requester dispatch; scheduling/worker prepare; capacity and storage admission. Closed slots, continuation and renewal depend on the same latest accounting state.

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
- 2026-11-21: GitHub confirms ticket 31 merged in PR #33. Ticket 43 merged in PR #45. Claim ticket 44 from `9cc7867` with no open feature PR.

## Answer

[PR #46](https://github.com/pedrodcp/mycelial-maf/pull/46) captures accounting
at the owning transactions listed in the [matrix](../44-accounting-matrix.md).
The [validation record](../44-validation.md) records exact settings and case
results. [Independent reviews](../reviews/44-code-review.md) record corrections
and remaining qualification gaps.

The owner selects a separate replay-byte measurement within the existing live
storage cap. Runtime quota intents use stable operation IDs. Exact TLS retries
use fresh DPoP and the original signed quota intents.

Mandatory cleanup stages its confirmed metadata charges within the live cap.
This leaves the business starting balance intact. Separate publication adds the
exact charges to signed accounting and releases only confirmed refunds.

The owner keeps decision results transient. A live original holder can retry
the same eligible condition or plan. Process loss retains unresolved quota.
Tickets 49 and 50 own epoch linkage, reconciliation and restore enablement.

Native quality passes with 525 tests and 819 opt-in skips at `7957116`.
All 16 selected serial Linux cases pass across `4549048` and `7957116`.
Standards and Spec pass the runtime changes and both corrected fixtures.
The results verify Q1, Q2 and Q3 in the matrix.

On 2026-12-29 installed tests close the last two parts. The
[fault coverage table](../44-accounting-matrix.md#fault-coverage) names a test for each
row and fault. The locked aggregate recheck holds the lock for at most 0.40 seconds
with the 4,096-relay limit reached; the safety lock wait is one second.
