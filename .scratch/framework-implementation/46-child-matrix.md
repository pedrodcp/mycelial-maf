# Child producer matrix

Ticket [46](issues/46-recovery-child-capture.md) starts from
`5b6e2b7c4ab08d0c90380d8519907699f37d083c` on `develop` (after ticket 44, PR #46).
The [approved specification](../framework/spec.md), the
[source inventory](31-source-coverage.md) `child` row and the
[independent evidence ADR](../../docs/adr/0002-independent-recovery-evidence.md)
define the capture rules. This matrix is the frozen, finite scope of ticket 46.
New behaviour outside these rows needs a separate issue.

Every row uses the same ordering. Custody holds an independently durable intent
before the owning SQL runs. The owning transaction commits the change and an
immutable relay together. A signed terminal is published before acknowledgement
or dependent fresh use. Mandatory restrictions (withdrawal, expiry, cancellation
intent, `never_accepted`, goal close) still commit while custody is down. They
leave a durable gap, so the pending proof stays visible. Records keep typed IDs,
revisions, digests, closed states and original clocks only. Message bodies,
decision metadata, contracts, credentials and free-text explanations stay in
their protected owners.

## Requester outgoing identities and bindings

| ID | Owning transition | Dependent use and installed check |
| --- | --- | --- |
| R1 | `requester.py:WorkRequester.start` inserts `work_searches`/`work_attempts`. This is the first outgoing attempt. It binds the deterministic `action_id`/`request_id`, provider, goal/operation/scope, root goal ref, the original `acceptBy`/`inputDueBy`/`completeBy`, candidate/request counts, policy activation/revision and `messageSha256`. | `advance` (preparing → allocate) and `_guard` refuse while the attempt intent or terminal is pending. Interrupt before SQL and before publication. An exact retry reuses the same action/request IDs and counters. A concurrent `start` for the same operation gets one attempt. |
| R2 | `WorkRequester.retry` authorizes a distinct request. It binds `retryOf`, the original `retryStartedAt`, `retryContract`, the `retryCheck` expiry, `retryProvider` and the unchanged `attemptsUsed`. | `start`'s retry branch (already `retry_capture_unavailable`) and `_scope(retry_authorization=True)` need R2's terminal. Restart and source loss keep the retry clock and attempt count. Two contending retries yield one authorization. |
| R3 | `WorkRequester.advance` moves the attempt from preparing to prepared. It binds `requestUnitRef` (allocation ID), the `terms` digest and the `approvalId` link. Ticket 45 owns the approval proposal. | `_send`, plus the terms comparison in `DelegationTracker.reconcile` and `GoalWorkTracker.reconcile`, need R3's terminal. An allocation claim alone is never provider acceptance. |
| R4 | The child branch of `WorkRequester.start` binds the parent to the child. It covers `parentTaskRef` and `parent_work.cancellation.children_state` with the parent revision bump in the same transaction. It also pins the parent `task_accepted` transaction, the `inherited_limits` digest and the parent `completeBy`. | `_scope(dispatch=True)`/`_parent`, `TaskCancellation.children_state` and `DelegationTracker.progress` deny or report pending while R4 is unpublished. A child can never extend the parent deadline or loosen inherited limits, during custody outage or after restart. |

## Negative, withdrawn and ambiguous outcomes

| ID | Owning transition | Dependent use and installed check |
| --- | --- | --- |
| N1 | `WorkRequester._send` records the dispatch claim (`claimId`, `state="uncertain"`, `dispatchedAt`, `attemptCharged`, `attemptsUsed+1`). This is the spent, possibly ambiguous send. Ticket 45 owns the approval consumption, recorded only in its own action capsule (decision 7). Ticket 48 owns the delivery receipt. | `broker.dispatch` (the HTTPS send) runs only after N1's terminal. Retry and attempt-limit checks count the spent claim. An exact retry never re-claims, and a lost reply stays `uncertain`. If N1 publication fails after the claim commits, later retries never dispatch the request: the attempt is spent and stays `uncertain` although nothing was sent (fail closed). Ticket 48 owns resuming a claimed but unsent request. |
| N2 | `WorkRequester.advance` records the provider's decision. Declined/expired/withdrawn sets `state="declined"` and may move the search back to `seeking`. Accepted records `taskRef`. Anything else, including a timeout, is `uncertain`. | `start` (next candidate or slot reuse), `retry` and the returned `_view` need N2's terminal. A timeout or missing decision never moves to declined or refunds an attempt. |
| N3 | Provider-side negative decisions in `work.py`: `WorkStore._close` called from `_process_acceptance`, `_admission_contract` and `_advance` (declined policy/contract/invalid/busy, expired), the initial decisions in `_receive`, and `_receive_withdrawal` (withdrawn plus the `work_withdrawals` tombstone). | `WorkStore.request` returns a non-pending decision only after N3's terminal. Withdrawal and expiry commit during custody outage with a gap. Ticket 44 C2's capacity release is retained. A delayed original request stays fenced. |
| N4 | Root-side controls in `goal_work.py`. `GoalWorkStore.close/_ensure/command` and `GoalWorkTracker.reconcile/_message` cover requestState, withdrawalState, cancellationState, availability and the persisted withdraw/cancel message IDs. | Requester `_guard` (the `goal_work` closed check), `GoalWorkStore.page` and the command response need publication. Goal close is a mandatory restriction. |
| N5 | `delegation_tracker.py:DelegationTracker.reconcile` records stop intent: `stopMessage` (`work.withdraw`/`task.cancel`) and `childState="never_accepted"` when there is no claim. It uses `DelegationTracker._save`. | `client.deliver` runs only after the stop-intent terminal. `children_state` counts `never_accepted` only from the published local no-claim fact. |

## Stopping, settlement, inheritance and guards

| ID | Owning transition | Dependent use and installed check |
| --- | --- | --- |
| S1 | `DelegationTracker.reconcile` records the observed child: `childState` (accepted/finished/never_accepted/uncertain), `childTaskRef`, `childExternalEffectState` and `rootReconciled`, as closed `AllocationTaskState`-style facts with the provider revision. | `TaskCancellation.children_state` turns the parent's `childrenStopState` to `confirmed` only from published S1 rows. An older or conflicting revision is rejected. |
| S2 | `cancellation.py:TaskCancellation.request` (owner/requester/goal/security), called from `_receive_cancel`, `command` and `_security_poll`. `work.py:WorkStore._advance_task` sets expiry cancellation intent. All are mandatory. | `WorkStore.continuation`, `delegation_authority`, `task()` and the command response. Denial applies during custody outage with a gap. The original reason and clock are kept. |
| S3 | `TaskCancellation.confirm/children_state/settle_pending`: confirmed/unconfirmed, the `cancelled` lifecycle and the `childrenStopState` aggregate. Ticket 47 owns the job stop. Ticket 44 C2 owns the request release. | `task_stopped`/`task_settled` used in `DelegationTracker`, `GoalWorkTracker._observe` and `allocations.py` need published S3 state before settlement or capacity reuse. Unknown children keep the hold. |
| S4 | `GoalWorkTracker._observe` records the root's observed child: taskLifecycle, `provider_revision`/`provider_sha256`, childrenStopState, externalEffectState and cancellationState. | `GoalWorkStore.page` and goal outcome use. Ticket 31's root `allocation_task_reconciled` is retained. Out-of-order reads keep the newer proof. A conflicting equal revision is rejected. |
| S5 | Inheritance and dependent guards. Child requests keep the original request, deadline and limits (R1/R2/R4 facts). | `_scope(dispatch)`, `_guard`, the `_send` context, `WorkStore.continuation` and `delegation_authority` deny while any R/N/S record for the attempt or parent is pending or unauthenticated. A bounded history scan covers older rows. Check retry, restart and source loss against the original clocks and limits. |

## Finished ticket 31 and later evidence retained, not redone

- Provider first acceptance `task_accepted`/`approved_task_accepted`
  (`recovery_work.py`, `control.recovery_work_acceptances`). Its guards
  `require_acceptance_publication` run at request/task/input/continuation/worker/owner reads.
- Root allocation claim, closure, first observation `allocation_observed` and
  accepted-task `allocation_task_reconciled` (`recovery_allocation_*.py`).
- Worker launch/stop/return/reconcile capsules (`recovery_worker_*.py`). They
  carry the child scope but the job remains ticket 47's.
- The `work_attempt` first-bound record (`recovery_records`) and the requester
  `retry_capture_unavailable` denial.
- Ticket 44: capacity admission/release (C1/C2) and inherited allocations (A1–A3).
- Not in this ticket: approval proposal/consumption (45), sessions (47),
  delivery receipts/sends (48), epoch linkage (49) and re-enablement (50).

## Exit

Every scope stays uncovered. `coverageScopes` stays empty and restored work stays
quarantined.

## Implementation decisions

Recorded under the user's 2026-11-21 direction to proceed with the recommended
option for each open question.

1. Child records are signed by the existing `recovery_journal_profile`. A
   v0079 enrollment table pins its digest, role and uid. Capture stays active
   once enrollment or a gap exists. No third profile setting is added.
2. N2 returns the spent attempt on a definite decline only when the capsule
   records an authenticated provider decision. A timeout or absent decision
   never refunds it.
3. Superseded by decision 7 when ticket 45 merged. N1 first used one atomic
   `["action", "child"]` capsule when the same claim consumed an approval.
   Message delivery remains ticket 48's.
4. S1 is the parent's child-scope view. The accounting-side
   `allocation_task_reconciled` capsule remains authoritative for capacity.
5. `childrenStopState` becomes `confirmed` only from published S1 rows. This
   deliberately keeps a parent `unconfirmed` while custody is pending.
6. Gaps are bounded separately from pending relays (review S-1). Gaps stay
   sticky until ticket 49 reconciliation. `MAX_PENDING_RELAYS` (4,096) counts
   only unpublished relays and only refuses ordinary changes. A mandatory
   change skips that check, so a capacity refusal never creates a gap. Gaps
   count against `MAX_GAPS` (4,096). A peer-originated gap on a subject without
   a request row is the N3 withdrawal-before-request tombstone. It also counts
   against `MAX_REQUESTER_GAPS` (64) for that requester, recorded in the new
   nullable `recovery_child_gaps.requester_id`. Over either bound, the
   withdrawal is refused with the retryable `journal_capacity_exceeded` (429)
   and the owning transaction rolls back. No tombstone, relay or gap is
   written. Mandatory changes on existing requests or tasks always commit and
   record their gap, even past `MAX_GAPS`. Operators keep custody available or
   restore it, and the poll then publishes the pending relays. Gapped rows stay
   denied, and they are never deleted by hand.
7. Merge with ticket 45 (`df05bf4`, 2026-11-22). Ticket 45's
   `RequesterActionChangePlan` (`requester_claim`) now records the dispatch
   claim and its approval consumption in its own action capsule. Ticket 45 is
   merged and reviewed, so its semantics stay unchanged, and the child capsule
   no longer repeats the consumption. N1 is a `["child"]`-only capsule:
   `ChildChangePlan` refuses any `approvalId` (`child_approval_scope`), and the
   N1 owner never passes one. When action capture is active, N1 adopts the
   action claim's deterministic `claimId` and `occurredAt`. An N1 intent whose
   recovered claim or clock differs (for example from a pre-merge legacy claim)
   fails closed with `conflict` (409) before the approval is consumed or the
   request is sent. R3 binds ticket 45's deterministic approval ID
   (`record_id(..., "requester-approval")`), and a differing recovered ID also
   fails closed. The child migration is renumbered `0079_child_changes` after
   `0078_action_lifecycle`, with backup `control_backup_v79.py` /
   `control-v79`. The custodian registry no longer needs the `action` scope
   for child records; it needs it only for an action journal.
