# Ticket 46 independent Standards and Spec review

Read-only review of `git diff origin/develop...HEAD` on branch
`claude/zealous-sagan-n725e8` (worktree `.claude/worktrees/t46`, HEAD `277ef51`).
It checks the change against the approved specification (A55, A77, A82), ADR 0002,
`implementation-and-operations.md`, `traceability.json`, the ticket 46 exit
criteria, the frozen [child matrix](../46-child-matrix.md) and AGENTS.md.
No tracked file was edited. No Docker or installed case was run. One focused
native unit run passes: `PYTHONPATH=src .venv/bin/python -m pytest -q -p no:cacheprovider
tests/test_child_capture.py -k "history_scan or free_text or unavailable_custody"`
(3 passed, 0.49 s). The `.venv` install is non-editable and stale against HEAD,
so the source tree has to be on `PYTHONPATH`.

CONFIRMED means the path was traced in code. PLAUSIBLE means the path exists,
but the runtime conditions were not reproduced.

## Verdict

**PASS WITH FINDINGS.** There is no P1. One P2 (S-1) should be fixed, or
explicitly accepted and documented, before the ticket closes. The remaining
findings are P3. Exit criteria 3 and 5 are correctly left unticked.

## Per-criterion table

| Criterion | Result | Evidence |
| --- | --- | --- |
| 1. Frozen finite matrix | Pass | `46-child-matrix.md` has R1–R4, N1–N5 and S1–S5, the retained ticket 31/44 slices and the decisions. `CHILD_OPERATIONS` maps 14 operations one-to-one (`recovery_child_change_types.py:386-401`). |
| 2. Intent before SQL, atomic relay, terminal before ack | Pass | `prepare` (`recovery_child_changes.py:311-380`) reserves the intent under the owner lock. `save` (`:429-477`) inserts the relay in the owning transaction, with a savepoint for mandatory changes. `publish` (`:545-565`) runs outside SQL. N1: `requester.py:1686-1690` publishes before `broker.dispatch`. N3 and S2 publish before receipt, request or task reads (`work.py:1250-1262`, `:2066-2071`, `:2164`). The migration trigger pins the role, xid and one terminal update, and forbids DELETE (`v0078_child_changes.py:51-79`). |
| 2a. Mandatory restriction during outage | Pass, see S-1 | A mandatory custody failure returns an unresolved preparation (`recovery_child_changes.py:377-380`). `save` validates the restriction and then retains a gap (`:440-447`, `:474-477`). |
| 3. Installed verification of every row | Open (correctly unticked) | `46-validation.md` "Known open items" lists the rows without installed cases. |
| 4. No bodies or free text; authn/authz; least privilege; limits | Pass, see S-3 | Strict, frozen, `extra="forbid"` facts with closed Literals, UUID patterns and UTC clocks (`recovery_child_change_types.py:76-200`). The free-text test is at `tests/test_child_capture.py:173`. Grants are SELECT/INSERT plus `UPDATE(terminal_receipt)` only (`operator.py:332-334`), and startup checks them (`store.py:265-267`, `:437-442`). The capsule is limited to 24 KiB (migration) and `CHILD_CAPSULE_BYTES`. History scans are bounded and deny on overflow (`recovery_child_changes.py:261-309`). The custodian pins child records to the agent producer, exact entities and transaction (`recovery_journal.py:_require_child_owner`). The profile's custodian UID must differ from the source UID (`recovery_child_changes.py:166-173`). |
| 5. Local checks, review, source inventory | Open (correctly unticked) | Native results are recorded for `ab33ee8`. HEAD changed a test afterwards (S-5). The inventory row and section link the matrix, validation and review (`31-source-coverage.md:89`, `:576-591`). |
| 6. Quarantine and no coverage claim | Pass | The module docstrings say producer evidence only (`recovery_child_changes.py:14-17`, `recovery_journal.py:ChildChangeIntent`). No `coverageScopes` change. The docs repeat "`child` remains uncovered". |
| A55 original identity, deadline, request | Pass (contributing slice) | Stable UUIDv5 keys plus `_original_proposal` recover the first IDs and clocks (`requester.py:540-578`, `recovery_child_changes.py:396-415`). `ParentBindingState.inherited` refuses a child deadline later than the parent (`recovery_child_change_types.py:190-200`). |
| A77 no payload values in control journals | Pass | Typed IDs, digests and closed states only. Backup `control-v78` source columns are in `control_backup_v78.py`. |
| A82 migration fenced, restore cannot erase | Pass | Downgrade is refused (`v0078_child_changes.py:83-85`). `SUPPORTED_CATALOGS` and `TABLE_SET_VERSION` are updated. The restore pairing check is in `restore_journal.py:178-179`. |
| Matrix owners and dependent guards | Pass | R1–R4/N1/N2: `requester.py:1179-1208`, `:1321`, `:1419`, `:1558`, `:1686`. The S5 guard `_child_history` is called from `_guard` (`:641-652`). R4 `_parent`: `:312`. N3/S2: `work.py:_begin_decision`, `_receive_withdrawal`. S2/S5: `continuation` and `require_child_history` (`work.py:216-224`, `:430-439`). S3: `_published_stop` (`cancellation.py:326-358`), the capacity reuse guard (`work.py:546`) and `allocations.py:764-769`. N5/S1: `delegation_tracker.py`. N4/S4: `goal_work.py`. |
| Framework stays general-purpose | Pass | There is no dataset-profiling or other domain logic in the new modules. |

## Findings

| ID | Sev | Status | Location | Finding | Fix |
| --- | --- | --- | --- | --- | --- |
| S-1 | P2 | CONFIRMED (code path); exploitation PLAUSIBLE | `recovery_child_changes.py:360-361`, `:377-380`, `:417-427`; `work.py:_receive_withdrawal` (`:864-960`) | Gaps are permanent. No code or grant deletes `control.recovery_child_gaps`, and ticket 49 has not yet built a reconciliation. Gaps also count toward `MAX_PENDING_RELAYS`. When pending plus gaps reach 4,096, every non-mandatory `prepare` (requester start, retry, prepare, dispatch, decision, settlement) fails with `journal_capacity_exceeded` for the agent's lifetime. A mandatory `prepare` catches that same capacity fault and writes another gap, so gaps keep growing past the cap. Only per-subject PKs and publisher quota bound them. One peer can fill the cap during any custody outage by sending `work.withdraw` for fresh unknown request IDs: each one is an `always`-mandatory N3 tombstone with its own (requester, request) subject. This turns a transient outage into permanent, agent-wide denial with no documented operator recovery. | Bound gaps separately from pending relays, for example per requester or peer, and do not let a capacity refusal itself mint a gap. Alternatively, exclude gaps from the global cap that non-mandatory prepares check. Document in `services.md` that gaps are sticky until ticket 49 reconciliation, and describe the operator procedure. Record the decision in the matrix. |
| S-2 | P3 | CONFIRMED | `work.py:2170-2184` (`delegation_authority`) | `publish_scope(TASK_FAMILY, task)` runs before the root-relationship check (`rootGoalRef.agentId != sender` → 404). Any authenticated peer with `peer:task:read` can trigger custody publication for another root's task. It can then see custody faults (`journal_unavailable`, `journal_conflict`) instead of `not_found`. No authority is granted, but the ordering departs from "authorize at the boundary first". | Check the root relationship in the first transaction (or before `publish_scope`), then publish. |
| S-3 | P3 | CONFIRMED | `docs/toolchain/services.md` "Child-task capture" | The section says a mandatory change "leaves a durable gap" and the row "stays denied". It does not say that gaps never clear in this release, that they consume `MAX_PENDING_RELAYS`, or that they need ticket 49 reconciliation. Operators cannot tell that an outage leaves permanent denial. | Add one paragraph covering gap permanence, the shared cap and the recovery owner. |
| S-4 | P3 | CONFIRMED | `.scratch/framework-implementation/map.md` (Ticket 46 section) | "The work is on branch `claude/46-e`. No feature PR exists yet." contradicts the ticket (`claude/zealous-sagan-n725e8`, PR #48) and `46-validation.md`. | Update the branch and PR link. |
| S-5 | P3 | CONFIRMED | `46-validation.md` "Validated commit and image" and "Native checks" | The record says the PR head (`30432fa`) has identical `src`, `tests` and `tools`. HEAD `277ef51` then changed `tests/test_worker_artifact_input.py`, the test that native pytest deselected as a root-host limit. The record covers neither the change nor a rerun of that test. | Add `277ef51` with the focused rerun result of `test_cleanup_failure_does_not_replace_a_completed_outcome`, and remove or update the deselection note. |
| S-6 | P3 | PLAUSIBLE (carried, F10) | `cancellation.py:_published_stop` via `children_state`; `recovery_child_changes.py:_profile` | Under the parent lock, each child re-reads and parses the profile file and verifies signatures. This is the deferred F10 lock-budget concern. The deferral is recorded honestly, but no follow-up issue is linked. | Load the profile once per call and batch the latest-relay query. Create and link a follow-up issue in `.scratch/`. Follow-up: [issue 60](../issues/60-bound-child-confirmation-lock-work.md). |
| S-7 | P3 | CONFIRMED (behaviour note) | `requester.py:1636-1690` | If N1 publication fails after the claim commits, `_send` raises before `broker.dispatch`. Every later `_send` returns at `"claimId" in record` and never dispatches. The attempt is spent and `uncertain` although nothing was sent. This fails closed and matches "lost reply stays uncertain", but a custody blip now costs an attempt. The matrix and docs do not mention it. | Document it in the N1 row and `services.md`, or record a claim-unsent marker that ticket 48 can resume. |

## Checked and not raised

- Custodian: `ChildChangeIntent` and `ChildChangeCapsule` pairing in replay,
  commit and restore. `_require_child_owner` binds the authority kind, entities,
  scopes and stable transaction. The scope-family exemption for an approved
  claim is limited to the exact `child_change_entities`.
- Provider-decision subjects (UUIDv5 over requester and request) stop
  cross-peer blocking. Receipt-path publication runs after the authenticated
  receive.
- `_resume_child` authenticates through `context_authority` before it
  publishes. It never repeats a mutation, and its query is bounded.
- Trigger, grants, runtime privilege check, backup columns, `SCHEMA_REVISION`
  and `SUPPORTED_CATALOGS` are consistent.
- Records contain no message bodies, decision metadata, contracts, credentials
  or explanations. `retry`/`cancel` reasons are closed Literals.
- The documentation does not advertise `child` coverage. `31-source-coverage.md`
  keeps "`child` remains uncovered", and the ticket keeps criteria 3 and 5 open.

## Resolution

| ID | Resolution |
| --- | --- |
| S-1 | Fixed in `05f6ae8`. `MAX_PENDING_RELAYS` (4,096) counts only unpublished relays and refuses only ordinary changes. A mandatory change skips it, so a capacity refusal never creates a gap. Gaps have their own `MAX_GAPS` (4,096) bound. An N3 tombstone gap on a request this agent has never seen also counts against `MAX_REQUESTER_GAPS` (64), tracked in the new nullable `recovery_child_gaps.requester_id` column of v0078. Over either bound, `_receive_withdrawal` refuses with retryable `journal_capacity_exceeded` (429) before the tombstone write, and the owning transaction rolls back, so no tombstone, relay or gap is written. Mandatory changes on existing requests or tasks always commit with a gap, even past `MAX_GAPS`. Recorded as matrix implementation decision 6. Tests are in `tests/test_child_capture_gap_bounds.py`. |
| S-2 | Fixed in `05f6ae8`. `delegation_authority` checks the root relationship in the first transaction, before `_membership` and `publish_scope`. A non-root caller gets `not_found` with no custody side effects. Unit test: `test_delegation_authority_hides_the_task_before_custody_side_effects`. |
| S-3 | Fixed in `05f6ae8`. `services.md` "Child-task capture" says that gaps stay sticky until ticket 49, count against `MAX_GAPS`, and keep their own row denied. It also gives the operator procedure and says not to delete gaps by hand. |
| S-4 | Fixed by the coordinator in the validation update. |
| S-5 | Fixed by the coordinator in the validation update. |
| S-6 | Deferred to [issue 60](../issues/60-bound-child-confirmation-lock-work.md), opened and linked from the F10 row of `46-code-review.md` in `05f6ae8`. |
| S-7 | Documented in `05f6ae8`, with no code change. The matrix N1 row and `services.md` say that an N1 publication failure after the claim commits leaves the request undispatched by later retries. That attempt is spent and stays `uncertain`, so it fails closed. Ticket 48 owns resuming a claimed but unsent request. |
