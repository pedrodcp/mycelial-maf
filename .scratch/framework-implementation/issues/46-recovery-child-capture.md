# 46: Complete the remaining child-task capture

Type: task
Status: done
Blocked by: 31
Milestone: M5
PR: [#48](https://github.com/pedrodcp/mycelial-maf/pull/48)
Updated: 2026-11-23

**What to build:** Complete the finite missing `child` producer/guard matrix
below, retaining all finished ticket31 slices. Do not enable restored work.

## Remaining transition list

1. Requester outgoing request/child identities and parent-child/delegation bindings.
2. Negative, withdrawn and ambiguous acceptance/send outcomes beyond finished provider acceptance and root observation families.
3. Observed child stopping and settlement, original request/deadline/limit inheritance, and dependent dispatch/reuse guards. Allocation claim is not provider acceptance.

## Owning and dependent boundaries

**Owning source inventory:** `WorkRequester.start/retry/advance` outgoing attempt identities and ambiguous acceptance; `DelegationTracker.reconcile/_save`; `GoalWorkStore`/`GoalWorkTracker` attempt/observation changes; provider `WorkStore.process` acceptance and task identity; `TaskCancellation.request/confirm/children_state/settle_pending`.

**Dependent uses:** Requester `_guard/_send`; provider admission and task/continuation guards; parent/goal cancellation settlement; `task_stopped/task_settled` decisions.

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
- 2026-11-21: Claim ticket 46 from `5b6e2b7` after ticket 44 merges in PR #46. The [matrix](../46-child-matrix.md) freezes rows R1–R4, N1–N5 and S1–S5. The user directs the recommended option for each open question. The matrix records these decisions:
  1. The existing `recovery_journal_profile` signs child records. A v0078 enrollment table pins its digest, role and UID. No new profile setting is added.
  2. N2 refunds a spent attempt only for an authenticated provider decline. A timeout or missing decision never refunds it.
  3. An approved dispatch claim uses one `["action", "child"]` capsule. Ticket 48 keeps message delivery.
  4. S1 is the parent's child-scope view. The accounting `allocation_task_reconciled` capsule stays authoritative for capacity.
  5. `childrenStopState` becomes `confirmed` only from published S1 rows. A parent stays `unconfirmed` while custody is pending.
- 2026-11-21: `recovery_child_change_types.py` and `recovery_child_changes.py` add the closed typed capture. Migration `0078_child_changes` adds the relay, enrollment and gap tables and control backup `control-v78`. The owners in `requester.py`, `work.py`, `goal_work.py`, `delegation_tracker.py` and `cancellation.py` use it. Provider-decision subjects bind the (requester, request) pair. Mandatory restrictions commit with a durable gap during custody outage and stay denied. `MAX_PENDING_RELAYS` bounds only pending relays and gaps. History scans are bounded per subject set. Unit tests cover the typed records, the bounds, the gaps and the review fixes. The [review](../reviews/46-code-review.md) records F1–F10. `ce8419c` and `dfe0dc3` fix F1–F9. F10 stays open. Installed PostgreSQL evidence is recorded in [46-validation.md](../46-validation.md). Installed coverage of every matrix row and Standards/Spec review stay open, so those criteria stay unticked. `coverageScopes` stays empty and restored work stays quarantined.
- 2026-11-22: The [Standards/Spec review](../reviews/46-standards-spec-review.md) is PASS WITH FINDINGS. `05f6ae8` bounds gaps per requester and authorizes delegation roots first. S-1 to S-7 are resolved, and F10/S-6 move to [ticket 60](60-bound-child-confirmation-lock-work.md). New installed cases cover concurrent contention, restart, source loss, R4/N5/S1 delegation and the S5 history bound. They found two product defects, fixed in `36f452a` and `c7d4832`. Every matrix row now passes through the installed service and SDK on `6aed599`, and the native checks pass with no deselect. See [46-validation.md](../46-validation.md). Criteria 3 and 5 are ticked.
- 2026-11-22: `733bfd5` merges `develop` (ticket 45, `df05bf4`). The child schema is renumbered `0079_child_changes` after `0078_action_lifecycle`, with backup `control-v79`. N1 is now a `child`-only capsule, and ticket 45's action capsule alone records the approval consumption (matrix decision 7). A conflicting claim fails closed. Native checks pass, and the child, ticket 45 and legacy installed cases pass on image `mycelial-m1:local`. One contention run and one ticket 45 requester run each failed once and were not reproduced. See [46-validation.md](../46-validation.md).
- 2026-11-22: The one post-merge source-loss failure was a product defect: `_guard` in the dispatch scope check denied while a concurrently committed root `goal_work` relay was unpublished, which stranded the spent claim. `1fa3adc` resumes committed relays and retries the dispatch at most twice; gaps and outages still deny. `9a956fe` merges develop (PRs #49, #50). Every installed case and the native checks pass on `9a956fe`; see [46-validation.md](../46-validation.md).

## Answer

The finite transition matrix in [46-child-matrix.md](../46-child-matrix.md) is implemented and
merged; the PR line above links it. The [validation record](../46-validation.md),
[code review](../reviews/46-code-review.md) and
[Standards/Spec review](../reviews/46-standards-spec-review.md) hold the evidence.
Restored work stays quarantined until tickets 49 and 50.
