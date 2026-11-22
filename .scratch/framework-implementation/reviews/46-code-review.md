# Ticket 46 independent code review

Read-only review of `git diff origin/develop...HEAD -- src tests` on branch
`claude/zealous-sagan-n725e8` (worktree `.claude/worktrees/t46`), against the
frozen [child matrix](../46-child-matrix.md), ADR 0002, AGENTS.md and the
ticket 44 template (`recovery_accounting_changes.py`). No files were edited.
Findings were checked by reading the code. No installed (PostgreSQL) run was made.

Status: CONFIRMED means the code path was traced end to end. PLAUSIBLE means the
path exists but depends on runtime conditions that were not reproduced.

## Standards / Spec findings

| ID | Sev | Location | Failure scenario | Recommended fix | Status |
| --- | --- | --- | --- | --- | --- |
| F1 | P1 | `recovery_child_changes.py:63,353-359`; migration `v0078` trigger (DELETE forbidden) | `MAX_RELAYS=4096` counts **all** rows in `control.recovery_child_changes`. Relays are immutable and never pruned. Every root/child attempt writes about 4 to 8 relays (R1, R3, N1, N2, N4/S4, N5/S1, S2/S3). After roughly 500 to 1,000 delegations in the agent's lifetime, each non-mandatory `prepare` (start, retry, prepare, dispatch, decision, settlement) fails with `journal_capacity_exceeded` and stays failed. Each mandatory restriction then leaves a sticky gap. The template has the same cap, but here it sits on the high-volume work path. | Bound only the **pending** rows (`terminal_receipt IS NULL`) or apply a per-subject cap. Alternatively, add an approved compaction or retention path for published relays. Record the decision in the matrix. | CONFIRMED |
| F2 | P1 | `work.py:2178-2212` (`poll`, `ORDER BY task_id LIMIT 4`, no cursor) with `cancellation.py:_begin_settlement` | An S2 intent that commits during a custody outage leaves a sticky `work_tasks` gap. `_begin_settlement` then always calls `prepare`, which calls `require`. That raises `journal_capture_pending`, so the settlement is deferred and the task stays `cancellation.state='requested'` forever. Once four such tasks have the lowest `task_id`s, every poll re-selects them. Background expiry (S2) and settlement for every other task stop. Legacy `requested` tasks eventually left the batch when their job stopped. A gap never clears. | Rotate with a cursor, as the pending-request loop does with `_pending_after`. Alternatively, exclude subjects with a gap or pending relay from the due batch, or select them after the other due tasks. | CONFIRMED (code path) |
| F3 | P2 | `delegation_tracker.py:376-415`, `cancellation.py:_published_stop`, `_poll` selection at `delegation_tracker.py:178-186` | The final reconcile pass saves the S1 relay and calls `children_state` **in the same transaction**. `_published_stop` sees the new relay as pending and returns `unconfirmed`. The pass commits with `rootReconciled=true` and `childState=finished`, and `_poll` then stops selecting that child. The unclaimed `never_accepted` path at `:290-302` never sets `rootReconciled`, so `'false'` never matches either. A parent whose cancellation is already `unconfirmed` (from an earlier `_confirm` while children ran) or whose lifecycle is `expired` is no longer selected by `work.poll`. It stays `childrenStopState=unconfirmed` permanently, even after the relay is published. Legacy confirmed it in the same pass. | After `_publish_best_effort`, recompute `children_state` and run `settle_pending` for the parent in a follow-up transaction. Alternatively, keep selecting children whose latest delegation relay is unpublished or whose parent aggregate is not `confirmed`. | CONFIRMED (code path) |
| F4 | P2 | `goal_work.py:~760-815` (`_reconcile`, `except ServiceFault:`) | `self.work._commit(...)` runs inside the `try` whose `except ServiceFault` treats any fault as provider unavailability. During a custody outage, or while an earlier relay is still pending (`journal_capture_pending` from `prepare`'s `require`), the non-mandatory S4 `root_child_observed` commit fails. The handler then records `availability="unavailable"` and possibly `cancellationState="unconfirmed"`. That is a fabricated observation, because the provider did answer. The result is a restriction, so it is mandatory and, while custody is down, also leaves a **permanent** gap on the goal_work row. That gap denies `_guard`/`page` for the attempt forever. `_deliver` already has `_PublicationPending` for this, but `_commit` does not. | Wrap the `_commit` calls inside the `try` (and `require_published`) so that journal faults go out through `_PublicationPending` or are re-raised unchanged. Do not reach the availability handler. | CONFIRMED |
| F5 | P2 | tests: `tests/integration/test_recovery_child_*_postgres.py` (6 cases) | Installed coverage covers only R1 and N1 to N2 (requester), N3 and S2/S3 without children (work), and N4 (goal close). Several items have no installed case: R2 contending retries, R1 concurrent `start`, R3, R4 binding/parent deadline, N5/S1 delegation stop and observation, S3 with children (which would catch F3), S4 out-of-order reads, S5 history-cap denial, and the source-loss evidence the ticket's exit criteria require. Many unit cases mock `ChildCapture`, so they cannot detect same-transaction ordering bugs such as F3 or F4. | Add installed cases per matrix row, or list the uncovered rows explicitly in `46-validation.md` and keep the exit criterion open. | CONFIRMED |
| F6 | P3 | `delegation_tracker.py:_captured_save` (`observed_revision == prior` check); `recovery_child_change_types.py:_validate_delegation` | S1 requires rejecting "an older or conflicting revision". At equal provider revision, only a `finished`→non-finished regression is rejected. `DelegationState` carries no provider digest, so a conflicting equal-revision observation is accepted (for example a different `childExternalEffectState` or `childTaskId` on first set). | Add a provider-view digest to `DelegationState` and reject an equal revision with a different digest, mirroring S4 `providerSha256`. | PLAUSIBLE |
| F7 | P3 | `recovery_child_changes.py:publish_due`/`publish_scope` (loop aborts on first fault) | A relay whose `commit_intent` fails permanently (custody conflict, or `_validate_relay` failure) is first by `ordinal`. Each `publish_due` pass aborts before the other 15, which blocks global background publication. This is inherited from the ticket 44 template. | Catch each key's fault, continue, and skip known-failing keys with backoff. | PLAUSIBLE |
| F8 | P3 | `cancellation.py:_lock`, `work.py:_lock_decision` (via `begin_child_change` before the mandatory `try`) | The mandatory S2/N3 paths run a revision-compare lock that raises `conflict` (409) outside the mandatory fallback. In `work.poll`, a conflict on one due task's expiry propagates out of the batch, because `poll` only catches `SQLAlchemyError`. That rolls back the other expiries in the same transaction. The rows are read without `FOR UPDATE` first, so a concurrent writer can trigger it. | Load the task/request `FOR UPDATE` before computing `before`, or isolate each due item in a savepoint and treat conflict as "retry next poll". | PLAUSIBLE |
| F9 | P3 | `requester.py:retry` key (`fresh={"search": {"retryStartedAt"}}`) | The R2 key includes `retryCheckExpiresAt`. A retry after an interruption before SQL with a re-issued conditional check (new expiry) derives a new key. It then mints a fresh `retryStartedAt`, so the original retry clock is not preserved, and the first custody intent is orphaned. | Also exclude the check expiry from the key, or bind the stable key to `(action, expected_request)` and compare the remaining facts with the retained proposal. | PLAUSIBLE |
| F10 | P3 | `cancellation.py:children_state` → `_published_stop` | Under the parent task lock, each of up to 1,024 attempts re-reads and re-parses the profile file (`_profile`) and runs two queries. Signature verification for every attempt can exceed the safety lock budget (the same concern as the open ticket 44 lock-duration finding). | Load the profile once per call. Fetch the latest delegation relay of all attempts in one bounded query. Measure against the lock timeout. | PLAUSIBLE |

## Checked and not raised

- Ordering: R1/R4 publish after commit and before `advance`. N1 publishes before
  `broker.dispatch`. N5 and goal-work stop messages are delivered only after
  `require_published`. Receipts, `request()`, `task()` and `command` publish
  then require. I found no publish inside an open owning transaction.
- Mandatory gaps: `save` uses a savepoint for mandatory relays, as in the 44 fix.
  A gap commits with the restriction. Unrepresentable legacy facts take the gap
  fallback.
- Capture inactive: each owner gates on `child.active()`, and `children_state`,
  expiry and settlement keep the legacy SQL.
- Cross-principal: the N3 subject is UUIDv5 over (requester, request). The
  `task.cancel` admission is relationship-scoped before `receive` touches the
  subject.
- N2: a timeout keeps `uncertain`. A refund needs an authenticated negative
  decision, and an older provider revision is ignored.
- Migration v0078: grants (SELECT/INSERT, UPDATE(terminal_receipt) only), the
  runtime privilege check, the immutable trigger, control backup v78 source
  columns, `SUPPORTED_CATALOGS`, `TABLE_SET_VERSION` and `SCHEMA_REVISION` are
  consistent. The restore pairing of `ChildChangeIntent`/`Capsule` is present.

## Resolution

Commits `ce8419c` and `dfe0dc3` fix F1–F9. The unit tests use the real
`ChildCapture` with an in-memory relay table and custodian.

| ID | Resolution |
| --- | --- |
| F1 | Fixed in `ce8419c`. `MAX_PENDING_RELAYS` bounds only unpublished relays and gaps. `MAX_HISTORY_RELAYS` bounds a history scan per requested subject set. |
| F2 | Fixed in `ce8419c`. A cursor rotates the `work.poll` due expiry and settlement batch. |
| F3 | Fixed in `ce8419c` and `dfe0dc3`. A follow-up transaction settles the parent after the S1/N5 relay is published. The poll keeps selecting captured children until the parent confirms. A child already published as stopped does not get its stop message again. |
| F4 | Fixed in `ce8419c`. Journal faults from goal-work observation commits bypass the provider-availability handler. |
| F5 | Partly addressed. Unit tests now cover the fixed paths with the real capture. The installed cases are recorded in [46-validation.md](../46-validation.md). The installed-verification exit criterion stays open. |
| F6 | Fixed in `ce8419c`. `DelegationState` has `providerSha256`. A conflicting view at an equal provider revision is rejected. |
| F7 | Fixed in `ce8419c`. `publish_due` and `publish_scope` try every key, then raise the first fault. |
| F8 | Fixed in `ce8419c`. Each due task runs in a savepoint. One 409 conflict does not roll back the batch. |
| F9 | Fixed in `ce8419c`. The R2 retry change key excludes the re-issuable check expiry. |
| F10 | Deferred to follow-up [issue 60](../issues/60-bound-child-confirmation-lock-work.md). This is the same open lock-budget finding as ticket 44. |

### Defects found later by installed runs

| Commit | Fix |
| --- | --- |
| `5b0fdff` | The provider request read resumes a committed acceptance publication once, outside SQL, instead of returning 503. |
| `ab33ee8` | The goal-work tracker publishes each commit before its next remote call. The requester resumes pending `goal_work` relays before its guard. |

See [46-validation.md](../46-validation.md) for the evidence.
