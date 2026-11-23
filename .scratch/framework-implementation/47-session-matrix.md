# Session producer matrix

Ticket [47](issues/47-recovery-session-capture.md) starts from
`5e591d8` on `develop`, which already contains tickets 44, 45 and 46. It runs on
branch `claude/47-session-capture`. The [approved specification](../framework/spec.md),
the [source inventory](31-source-coverage.md) `session` row and the
[independent evidence ADR](../../docs/adr/0002-independent-recovery-evidence.md)
define the capture rules. This matrix is the frozen, finite scope of ticket 47.
New behaviour outside these rows needs a separate issue.

Every row uses the same ordering. Custody holds an independently durable intent
before the owning SQL runs. The owning transaction commits the change and an
immutable relay together. A signed terminal is published before acknowledgement
or dependent fresh use. Mandatory restrictions (interruption, session revocation,
the decision-job `lost` close) still commit while custody is down. They leave a
sticky gap, so the pending proof stays visible. Records keep typed IDs,
generations, revisions, digests, closed states and original clocks only. Session
tokens and their verifiers, task input, checkpoint state bytes, worker output,
handler bodies, credentials and free-text reasons stay in their protected owners.

Session expiry, a coordinator fence, policy or membership withdrawal and a
revoked channel are denials. None of them proves that a worker process stopped.
Only an installed supervisor observation of the original stable job and exact
channel generation proves stopping. Only that published observation can release
running or return capacity, a decision slot, or authorize a continuation.

## Legend

**Rule.** `M` means mandatory: the change commits during custody outage with a
sticky gap. `O` means ordinary: without custody the change is refused, and the
legacy state stays as it was.

**Shape.** `ITR` is intent, then atomic SQL and relay, then terminal before
acknowledgement. `IGR` is the mandatory form: intent if custody is available,
atomic SQL and either relay or gap, then terminal when custody returns.
`guard` means no new record; the row is a dependent check over existing records.

**Proof.** Each row needs these cases, through the named public API, SDK or
installed compatibility seam, unless the row says otherwise:

- `N` normal behaviour, with publication before acknowledgement.
- `O` unavailable custody (ordinary rows are refused; mandatory rows commit a
  gap and dependents stay denied).
- `S` interruption before SQL, and after SQL but before terminal publication.
- `R` exact retry and restart reuse the same deterministic key, IDs and clocks.
- `C` a concurrent conflicting use gets one winner; the loser changes nothing.
- `L` source loss: historical publication from retained metadata never reruns
  code, re-issues a channel or releases a hold.

## 1. Worker roles and job generations outside the finished subsets

A continued job (K1) has a new `jobId`, the original `attemptId` and the next
channel generation. Ticket 31's capsules bind every transition to the task's
first `worker_launch_claimed` record. Its tables allow one launch and one stop
per task (`recovery_worker_launches.task_id` PK, `recovery_worker_stops.task_id`
UNIQUE). A continued job therefore has no captured root today. The W rows give
it the same transitions as a first job, rooted at its K1 continuation record.

| ID | Owner and transition | Rule, shape, scope | Guarded dependent uses | Proof specifics |
| --- | --- | --- | --- | --- |
| W1 | `workers.py:WorkerStore.replace_session/_replace_session` on a continued job. It binds the K1 root and the latest committed generation, and increments the job and session generation. | O, ITR, `session` | `context`, `guard`, `action`, `_job_current` and the new token return. They need the W1 terminal and the full chain from K1. | N, O, S, R, C (two replacements of one generation), L. The old token stays dead after restart. |
| W2 | `recovery.py:ExecutionRecovery.checkpoint/_checkpoint` on a continued job. It saves state metadata, makes one storage charge and binds the K1 root plus the latest generation. | O, ITR, `accounting`+`deletion`+`session` | The checkpoint acknowledgement and a later K1 that uses this checkpoint. | N, O, S, R, C (saved-checkpoint recheck under the storage lock), L. Custody holds no state bytes. |
| W3 | `workers.py:WorkerStore.finish/_finish` on a continued job. It records stop evidence, revokes the session, sets the task outcome, releases one running and one return slot, and records the optional result gap. | O, ITR, `accounting`+`child`+`session` | Public completion, owner and peer task reads, `require_capacity_publication` and scheduling reuse. | N, O (the outage falls back to I1, keeping holds), S, R, C (a finish racing a replacement), L. |
| W4 | `workers.py:WorkerStore.return_pending/_return_pending` on a continued job. It returns the task to its reserved pending place when the original bound has not elapsed. | O, ITR, `accounting`+`child`+`session` | Acknowledgement, public task reads and aggregate capacity reuse. | N, O (falls back to I1), S, R, C (owner cancellation after the intent), L. An elapsed bound creates no pending place. |
| W5 | `recovery.py:ExecutionRecovery.reconcile_stopped/_reconcile_stopped` and `recovery_worker_stop.py:propose_reconciled_stop` on a continued job interrupted by I1/I2. It records stop evidence, moves capacity and records a `wait_for_evidence` decision. | O, ITR, `accounting`+`child`+`session` | Acknowledgement, capacity reuse, a later K1 and `TaskCancellation.settle_pending`. | N, O, S, R (including the lost-reservation reply), C, L. |
| W6 | `workers.py:WorkerStore.run_prepared` moves the job from `starting` to `running` and sets the task `executionObservation=running` before dispatch. Decision 9: no separate record. | n/a, guard, `session` | The next owned transition (W1/W3/W4/I1/I2, or ticket 31's bespoke stop) must bind the exact before job and task digests. Restore treats `running` as `unknown`. | N and L only. The next capsule's before digest matches the running row. A restored `starting` or `running` job stays unknown and keeps its holds. |
| D1 | `decisions.py:DecisionStore.prepare` inserts `decision_jobs` (job and session, `occupied=true`) and binds the quota owner `uuid5(invocation,"decision-launch")`. It covers roles `policy_check`, `planning_condition`, `goal_check`, `result_validator` and `ranker`. | O, ITR, `session` | `runner.run` (process dispatch), `DecisionStore.guard/_session`. | N, O (no process starts), S, R (the same invocation fails `job_already_dispatched`), C (two prepares against the two-slot limit), L. |
| D2 | `decisions.py:DecisionStore._execute/_close` with installed stop evidence. It writes `worker_evidence`, `state=stopped`, revokes the session, sets `occupied=false` and records the closed outcome. | O, ITR, `session` | The result is returned to its consumer (`evaluate_policy`, `evaluate_condition`, `goal_outcomes`, `validation`, `performance`, the planning goal check). The slot is reused only after the terminal. | N, O (degrades to D3: the slot stays occupied and the consumer gets `failed_decision`), S, R, C, L. |
| D3 | `decisions.py:DecisionStore._close` without stop evidence: `state=lost`, the session is revoked and the slot stays occupied. | M, IGR, `session` | Slot reuse and `_check_result` reuse stay denied. | N, O (the change commits and records a gap), S, R, L. |
| D4 | `decisions.py:DecisionStore.reconcile`. A launcher `close` observation of an occupied job runs `_close` as `interrupted` with stop evidence and frees the slot. | O, ITR, `session` | Slot reuse needs the D4 terminal, and the D1/D3 parents must be published. A D3 gap keeps the slot occupied. | N, O, S, R, C (two reconciles), L. |
| D5 | `decisions.py:DecisionStore._check_result` reuses a retained valid decision. | n/a, guard | It requires a published D2/D4 terminal for the exact `job_id`, generation, `worker_instance` and holder. | N, plus a pending or gapped close that is refused. |

No other role has an owning transition in the source. `planner`, `adapter`,
`schema_validator` and the `yielded`/`stop_requested` job states have no
launcher or producer. The closed session types refuse them, and adding a
launcher for them needs a separate issue.

## 2. Mandatory interruption and revocation, and remaining stop paths

Every I record binds the original stable `jobId`, `attemptId`, `sessionId`,
the exact channel generation, holder, coordinator generation and the
head record hash of the job's root chain (ticket 31's launch or replacement, or
K1/W1). It also keeps the original `revokedAt` and the task clocks. It never
releases capacity or confirms cancellation.

| ID | Owner and transition | Rule, shape, scope | Guarded dependent uses | Proof specifics |
| --- | --- | --- | --- | --- |
| I1 | `workers.py:WorkerStore.interrupted(job_id)` on the caller's own job. It runs after a post-dispatch `ServiceFault`, `SQLAlchemyError` or `OSError` in `run_prepared`, an executor `RuntimeError` in `poll`, and a custody or CAS failure in `return_pending`. It goes through `_revoke(state="lost")` and sets the task `progress=recovering`, `executionObservation=unknown` and cancellation `requested`→`unconfirmed`. | M, IGR, `child`+`session` | `reconcile_stopped` (W5/I4), K1 (it needs `stopped`), scheduling's lost count, `TaskCancellation.settle_pending` (I5) and `_sweep_staging`. Owner and peer reads show the restricted state with the proof pending. | N, O (commits with a gap and dependents denied), S, R (the same key on a repeated call; an already revoked row is a no-op), C (an interrupt racing a finish or replacement: one CAS winner), L. |
| I2 | `workers.py:WorkerStore.interrupted()` with no job, called from `poll` at the runtime-restart sweep. It revokes every active session held by another holder. | M, IGR, `child`+`session`, bounded batches (decision 7) | Same as I1. A fresh launch for the same task is still refused by `job_already_dispatched`. | N, O, S, R (a restart in the middle of a batch resumes with the same keys), C (two runtimes sweeping), L. |
| I3 | An I1/I2 interrupt whose parent is not published: the launch or replacement relay is still pending, or the job predates enrollment (legacy, uncaptured). | M, IGR, `child`+`session` | The record carries `parentState` = `published`/`pending`/`uncaptured` and the known hash. An `uncaptured` or `pending` parent never authorizes W5/I4 or K1. | N for each `parentState`, plus O. The legacy job keeps `worker_launch_capture_required` and its holds. |
| I4 | `recovery_worker_stop.py:propose_reconciled_stop` and `recovery.py:_reconcile_stopped`. A reconciled stop of a `lost` job must bind the published I1/I2 record: its hash, generation, `sessionId` and original `revokedAt`. | O, ITR (an extension of ticket 31's `worker_stop_reconciled` plan) | A pending or gapped interrupt refuses with `journal_capture_pending` and the holds stay. | N, O, S, R, C, plus a gapped interrupt that is refused. |
| I5 | `cancellation.py:TaskCancellation.settle_pending` on a `lost` job. This is ticket 46 S3's owner; ticket 47 only adds the guard. | n/a, guard | `unconfirmed` settlement of a lost job requires the published I-record for that job. | N, plus a pending or gapped interrupt that leaves cancellation `requested`/`unconfirmed` without settlement. |
| I6 | Lazy denials in `WorkerStore.context/guard/action/_prepare_result/_finish` and `DecisionStore._session/guard`: session `expiresAt`, coordinator fence, policy or membership withdrawal, and handler deactivation. | n/a, guard, no SQL and no record | These deny channel use. They never set `stopped`, release capacity or a slot, or satisfy K1/W5. | N and O: denial during custody outage. L: restored expiry uses the original captured `expiresAt`. |

## 3. Checkpoint continuation and retained-checkpoint lifecycle

| ID | Owner and transition | Rule, shape, scope | Guarded dependent uses | Proof specifics |
| --- | --- | --- | --- | --- |
| K1 | `recovery.py:ExecutionRecovery.continue_checkpoint`, `CheckpointLaunch.validate/commit` and the recovery branch of `workers.py:WorkerStore._prepare`. In one transaction it: archives the old job to `worker_history`, sets the checkpoint `consumed=true`, records the `continue_checkpoint` decision and upserts the new job and session (new `jobId`/`sessionId`/`resultId`, the original `attemptId`, generation+1). It also moves capacity `pending-1`/`running+1`/`return_reserved+1`, sets the request `reserved=false`, sets the task `running` and makes one storage charge. It replaces today's `worker_continuation_capture_required` denial. | O, ITR, `accounting`+`session` | The returned session, `run_prepared`, `context/guard/action`, owner and peer task reads (`require_launch_publication` generalized to the job root) and capacity reuse. | N, O (refused; the checkpoint stays unconsumed), S, R (key `uuid5(checkpointId,"continuation")` keeps the same IDs), C (two continuations of one checkpoint, or a continuation racing owner cancellation or expiry: one winner, the other changes nothing), L (historical publication never relaunches). |
| K2 | `CheckpointLaunch.validate`: compatibility and ledger guard for the checkpoint a continuation consumes. | n/a, guard | It requires a published checkpoint creation (ticket 31 or W2). It requires the previous job's published stop (ticket 31 stop/return/reconcile, or W3/W4/W5) with `stopped`/`never_started` evidence for the same job, generation and holder. No I-record may be pending or gapped. Input, ledger, profile and handler digests and `actionReceiptRefs` must match. `completeBy` must be no later than the previous job's. | N, plus a pending stop, a pending creation, a changed ledger, an unresolved effect and a consumed checkpoint, each refused. |
| K3 | Lazy checkpoint expiry: `now >= worker_checkpoints.delete_by`, or the `output_expiry` source bound. This includes the bound shortened by the retention-policy trigger in `v0025`. | n/a, guard | K1 refuses with `checkpoint_unavailable`. Expiry never consumes, deletes or releases anything by itself. | N and O. L: restore uses the captured `deleteBy` and the removal bound, never a later clock. |
| K4 | `recovery_worker_checkpoint.py:publish_checkpoint_removals/_publish_removal` for checkpoints whose creation is W2 (a continued job) or which K1 consumed. Each removal binds the creation's terminal hash, plus K1's terminal hash when the checkpoint was consumed. | O, commit-only relay after mandatory cleanup (the R7 shape), `deletion` | Restore, the checkpoint projection and the custodian join. Cleanup (`cleanup_expired_payloads`) never waits for it. | N, O (cleanup still succeeds and the publication stays pending), R, L. |
| K5 | Retained metadata: `control.worker_checkpoints`, `worker_history`, `recovery_decisions` and `worker_evidence`. The source never deletes them. Decision 11: no cleanup transition is added. | n/a, guard | K1/K2 read them, and each record stays bound by its creation or K1 capsule. | N: after payload removal, the metadata and capsules still authenticate K2 refusal and restore. |

## Finished ticket 31 evidence retained, not redone

- First capability launch `worker_launch_claimed`:
  `src/mycelial/services/recovery_worker_launch.py` (`propose_launch`,
  `reserve_launch`, `retain_launch`, `publish_launch`,
  `require_launch_publication`), table `control.recovery_worker_launches`
  (`migrations/versions/v0052_recovery_worker_launch.py`),
  `tests/integration/test_recovery_worker_launch_postgres.py`,
  `reviews/31-worker-launch.md`, `reviews/31-worker-replay.md`.
- Supervisor channel replacement `worker_session_replaced`:
  `recovery_worker_session.py` (`propose_replacement`, `verify_session_history`,
  `publish_replacements`), `v0053_recovery_worker_session.py`,
  `tests/integration/test_recovery_worker_session_postgres.py`,
  `reviews/31-worker-session.md`.
- First capability finish `worker_stopped`: `recovery_worker_stop.py`
  (`propose_stop`, `reserve_stop`, `retain_stop`, `publish_stop`,
  `require_stop_publication`, `require_capacity_publication`),
  `v0054_recovery_worker_stop.py`,
  `tests/integration/test_recovery_worker_stop_postgres.py`,
  `reviews/31-worker-stop.md`.
- Return to pending `worker_returned` (`propose_return`), `v0055`,
  `test_recovery_worker_return_postgres.py`, `reviews/31-worker-return.md`.
- Trusted reconciled stop `worker_stop_reconciled` (`propose_reconciled_stop`,
  `authenticate_reconciled_stop`), `v0056`,
  `test_recovery_worker_reconcile_postgres.py`,
  `reviews/31-worker-reconciliation.md`.
- Checkpoint creation `worker_checkpoint_created`
  (`recovery_worker_checkpoint.py:propose_checkpoint/existing_checkpoint/retain_checkpoint/require_checkpoint_publication`),
  `v0057`, `test_recovery_worker_checkpoint_postgres.py`,
  `reviews/31-worker-checkpoint.md`.
- Retained-state removal `worker_checkpoint_state_removed`
  (`publish_checkpoint_removals`), `v0058`. This is ticket 41 R7.
- The captured-continuation denial `worker_continuation_capture_required`
  (`workers.py:_prepare`), the restore effective-view local session revocation
  (`restore_denials.py`), and the passive projections
  `restore_worker_projection.py` and `restore_checkpoint_projection.py`.
- Component results: `evidence/31/qualification.json` (`workerCheckpointCapture`
  and the worker entries) and the schema 52–58 paragraphs in `31-source-coverage.md`.
- Ticket 44 C4 (running/return capacity through these capsules), ticket 45 broker
  action guards used by `ExecutionRecovery.ledger`, and ticket 46 S3 (cancellation
  settlement) stay as they are.

## Out of scope

- Ticket 49 owns epoch qualification, latest-state replay of the new kinds,
  live reconciliation and closing gaps. Ticket 50 owns positive re-enablement.
- Ticket 41 R7/D13/D16 own payload removal and first bounds. Ticket 44 owns
  numeric quota. Ticket 46 owns the cancellation and children state machines.
  Ticket 48 owns delivery.
- `session` stays uncovered, `coverageScopes` stays empty and restored work
  stays quarantined. Session expiry or revocation alone never proves that a
  worker stopped.

## Implementation decisions

Recorded under the user's direction to proceed with the recommended option.

1. Decision 1: add a generic `SessionCapture` (`store.session`) in a new
   `recovery_session_changes.py` with closed state kinds in a new
   `recovery_session_change_types.py`, mirroring `ChildCapture`. Ticket 31's
   bespoke capsules and tables stay unchanged. Reason: tickets 44–46 use this
   shape. It gives mandatory rows a sticky gap, which the bespoke worker tables
   lack. It also avoids rewriting immutable ticket 31 triggers.
2. Decision 2: sign with the existing `recovery_journal_profile`. Session
   capture is active whenever `require_work_profile` is true or a session gap
   exists. No new enrollment table is added. Reason: every new row extends a job
   chain whose root is signed under the work enrollment. A separate activation
   switch could let one job start captured and stop uncaptured.
3. Decision 3: each stable job has exactly one root, either ticket 31's
   `worker_launch_claimed` (first job) or K1 (continued job). A shared helper
   `job_root(store, connection, job_id)` resolves it by `job_id`. The ticket 31
   `propose_*` functions call it, and W1–W5 for continued jobs are recorded as
   session changes. Reason: the bespoke tables allow one launch and one stop per
   task, so a second job cannot use them.
4. Decision 4: one migration, `v0080_session_changes`, with backup
   `control_backup_v80.py`. It adds `recovery_session_changes` and
   `recovery_session_gaps`. It replaces the `worker_jobs(job_id)` foreign keys
   of `recovery_worker_launches`, `recovery_worker_sessions` and
   `recovery_worker_stops` with a trigger on `worker_jobs`. That trigger refuses
   any `job_id` change unless the old row is already archived, identical, in
   `worker_history` with `stopped` job and `revoked` session state. Reason: the
   K1 upsert (`ON CONFLICT (task_id) DO UPDATE SET job_id=...`) violates those
   foreign keys as soon as a captured first job exists. No captured job may
   disappear.
5. Decision 5: I1–I3 and D3 are always mandatory. The other producer rows are
   ordinary. Mandatory rows commit on existing jobs even past `MAX_GAPS`, the
   same as ticket 46 decision 6. `MAX_PENDING_RELAYS` refuses only ordinary rows.
6. Decision 6: gaps are sticky until ticket 49. A pending or gapped I-record
   denies W5/I4, K1 and `settle_pending` with `journal_capture_pending`, and the
   running/return holds stay. Reason: this never turns an unknown execution into
   a known stop. The operational cost is in the risks below.
7. Decision 7: the I2 sweep handles at most 16 jobs per transaction, ordered by
   `job_id`, and at most 16 pages per `poll`. The key is
   `uuid5(jobId, f"interrupt:{generation}:{sessionId}")`. Reason: this bounds
   the custody calls made while the storage and coordinator locks are held, and
   makes restart resume with the same keys.
8. Decision 8: DecisionStore decision jobs are the "other worker roles". When
   custody is unavailable for a D2 close, the change degrades to a mandatory
   D3-shaped close: the session is revoked, the slot stays occupied and the
   consumer receives `failed_decision`. D rows use the `session` scope only.
   Reason: these are the only non-capability job and session owners in the
   source. Slot occupancy is a local concurrency limit, and the quota charge
   already has its ticket 44 binding.
9. Decision 9: W6 (`starting`→`running`) gets no separate record. The next owned
   transition binds the exact before digests, and restore treats `running` as
   `unknown`. Reason: `running` only narrows `unknown`, so losing it is
   conservative. A record per dispatch would add a custody round trip before
   every process start and add no denial.
10. Decision 10: K1 records the previous job's stop terminal hash, the checkpoint
    creation terminal hash, `checkpointId`, `stateSha256`, the input, ledger,
    profile and handler digests, the `actionReceiptRefs` digest, the original
    `attemptId`, the previous `completeBy`, and the new
    `completeBy = min(previous, accepted, input and reference bounds)`. Its
    scopes are `accounting`+`session`. W3/W4/W5 use `accounting`+`child`+`session`,
    W2 uses `accounting`+`deletion`+`session` and W1 uses `session`, matching
    their ticket 31 counterparts. Reason: ticket 44 C4 and ticket 46 S3 already
    rely on those scope sets.
11. Decision 11: no deletion transition is added for retained checkpoint, history,
    decision or evidence metadata (K5). Reason: the source never deletes them, and
    adding cleanup would be new behaviour that needs its own issue.
12. Decision 12: I records use the scopes `child`+`session`. Reason: they change
    the task cancellation state (`requested`→`unconfirmed`), which is ticket 46's
    `child` state, and the job channel.
13. Decision 13: the custodian and restore reader authenticate the new kinds
    (signature, closed typing, parent link to the job root) and count them as
    deferred. They never project them positively. Reason: latest-state joins are
    ticket 49's.
14. Decision 14 (WP1): an interruption whose closed facts can't be represented
    (for example a legacy row) or whose job root doesn't authenticate still
    revokes the channel. It records a gap under its stable key instead of a
    relay. Reason: a mandatory restriction never fails on its proof, which is
    ticket 46's fallback, and the gap keeps every dependent denied.
15. Decision 15 (WP1): `interrupted(job_id)` keeps the legacy selection, so an
    I1 call also sweeps other holders' active sessions. The caller's job sorts
    first. The decision 7 page bounds apply whether or not capture is active,
    so a sweep larger than 256 jobs finishes on later polls. Reason: I1 is never
    deferred behind a long sweep, and the lock hold stays bounded.
16. Decision 16 (WP1): an interruption has no acknowledgement. Its terminal is
    published right after the owning commit, and a failure leaves the relay
    pending. `poll` calls `store.session.publish_due()` after the sweep and
    ignores `ServiceFault`/`OSError`. Dependents stay denied while it is
    pending. Reason: the restriction must never be undone or retried as SQL.
17. Decision 17 (WP1): I5 settles a lost job only when the latest session
    change of the job is published and its after state matches the stored job:
    `lost`/`revoked`, the same generation and `sessionId`, and the same job and
    session JSON digests. A lost job with no record (lost before enrollment)
    stays unsettled. Reason: fail closed, decision 6.
18. Decision 18 (WP1, WP0 type addition): `JobChannelState.taskProgress` is
    optional, because a task view has no `progress` once its lifecycle closes
    while the job row can still hold an active channel. Interruption keeps the
    lifecycle and sets `recovering` only for an open task. WP2's W3 states for
    a closed task rely on the same field.
19. Decision 19 (WP4, resolved by decision 40): a removal of a checkpoint
    created by W2 (`checkpoint_saved`) could not be published at first. Its SQL
    removal proof kept `checkpoint_removals_pending` true and
    `publish_checkpoint_removals` failing with `journal_capture_pending`. The
    removal marker's foreign key named only ticket 31's creations, the custodian
    and restore joins accepted only a ticket 31 creation, and `CheckpointState`
    had no state byte count or provider agent. Decision 40 closes all three, and
    the "unpublishable" fallback is gone. Cleanup never waited for it.
20. Decision 20 (WP4): a removal of a checkpoint that K1 consumed names the K1
    terminal in an optional `consumptionRecordHash`. The field is omitted when
    unset, so ticket 31 removal records keep their canonical bytes and binding.
    The custodian and the restore reader require it exactly when a committed K1
    of that checkpoint precedes the removal, and refuse a K1 committed after
    the removal. The source finds K1 by the frozen key
    `uuid5(checkpointId, "continuation")` (`continuation_change_key`), and
    publishes a pending K1 first. A consumed flag without that K1, or a K1
    without the flag, is `checkpoint_evidence_conflict`. Reason: the source
    serializes K1 and payload cleanup under the storage lock, so a removal can
    never be followed by a real continuation of the same state.
21. Decision 21 (WP4, K5): decision 11 is enforced by tests, not by a new
    trigger. No source module or migration deletes or truncates
    `control.worker_checkpoints`, `worker_history`, `recovery_decisions` or
    `worker_evidence`, and the runtime role has no `DELETE`, `TRUNCATE` or
    `ALL` on them. Payload cleanup deletes only `payload.worker_checkpoints`.
    Review C-2 later added one trigger: `worker_history` is append-only
    (`retain_worker_history`), because after K1 the old relays name only the
    archived row. The other three tables stay enforced by tests and grants.

22. Decision 22 (WP2, K1): K1 reserves its plan without a `proposal`. An exact
    retry after interrupted SQL re-reserves the identical plan (same key
    `continuation_change_key(checkpointId)`, same derived job, session, result
    and decision IDs, same `completeBy`) and commits with fresh creation
    clocks. Reason: those clocks were never committed or observed, and binding
    the full after-state would leave a continuation permanently stale once any
    other task moved aggregate capacity.
23. Decision 23 (WP2): continued-job identities are derived, never random: the
    stop evidence ID `derived_identity(job, "stop-evidence:<generation>")`, the
    W1 next session ID `derived_identity(job, "session:<generation+1>")` and
    the W2 checkpoint ID from the job, generation and a digest of state,
    profile and ledger. W1/W3/W4/W5 keys are
    `uuid5(job, "<operation>:<generation>:<sessionId>")`; W2's is
    `uuid5(checkpointId, "checkpoint_saved")`. Racing callers share one intent
    and the owning row lock picks one SQL winner.
24. Decision 24 (WP2, W4): when the original bound elapsed, a continued job's
    return records `job_finished` (one running and one return hold released,
    no pending place), since `job_returned` requires an open task.
25. Decision 25 (WP2, W6 risk): every continued-job transition checks on the
    source side that the owning row is exactly the latest published
    after-state; only the untracked `starting`→`running` step is projected
    back (state and `updatedAt` = session `issuedAt`). Session record,
    identities, holder and coordinator generation must be unchanged and the
    task may only advance. A head whose plan names an unpublished root (I3)
    never authorizes a later transition.
26. Decision 26 (WP2, I4, ticket 31 type addition): `WorkerReconcileStopPlan`
    gains an optional `interruptRecordHash`, omitted when `None`, so earlier
    bindings are unchanged. A first job's reconciled stop binds the published
    `job_interrupted` record with key `interrupt_key(...)` and checks its
    generation, session, `revokedAt` and digests. No custodian rule was added
    for it: like the before digests, it is bound by the producer signature and
    checked on the source side. A continued job's W5 names that record as its
    parent instead.
27. Decision 27 (WP2): ticket 31 verification follows a first job into
    `worker_history` after K1 (stop, checkpoint creation and launch checks; the
    returned pending place is then expected to be consumed).
    `require_capacity_publication` joins launches by `job_id`, and covers
    continued jobs through every pending W3/W4/W5 relay plus every current
    stopped continued job (a published relay stays published).
28. Decision 28 (WP2, K2): with capture active a continuation refuses `yielded`
    stop evidence (no installed producer records it).
29. Decision 29 (WP2, W2): `CheckpointState.chargedBytes` is the checkpoint's own
    storage charge (8192 control bytes plus the state bytes), not the relay.

WP3 (D1–D5) implementation decisions 30–36, each the fail-closed option:

- Decision 30: with capture active, a close whose relay is pending or gapped still
  counts against the decision slot limit in `prepare`, even after its SQL set
  `occupied=false`. Reason: the slot is reused only after the terminal (D2/D4).
- Decision 31: with capture active, the consumer receives `failed_decision` for any
  close that is not a published D2: a D3 lost close, a degraded D2 and a D2
  whose terminal publication failed after commit. Nothing is cached for reuse.
- Decision 32: decision 8 degrades a D2 on any capture failure (custody loss, an
  unpublished or uncaptured D1 chain, a refused relay or an SQL error inside
  the D2 savepoint). The degraded close discards the stop observation: no
  `worker_evidence` row, `worker_instance=NULL`, `outcome` = the role's
  `failed_decision` state. Only D4 can later free the slot.
- Decision 33: D4 is refused, keeping the slot occupied, for an uncaptured decision
  job (`worker_launch_capture_required`) and while any change of the row is
  pending or gapped (`journal_capture_pending`). A repeated `reconcile` of a
  closed captured job returns only once its close is published.
- Decision 34: when D3 cannot authenticate the D1 chain, it commits with a gap: it
  prepares with an elapsed custody deadline and an `uncaptured` root, so no
  intent with an unverified root is reserved. A row or retry that cannot be
  described, or a retry whose reserved proposal differs, also commits with a gap.
- Decision 35: a captured D1 derives its session ID
  (`derived_identity(invocation, "decision-session")`), and D2/D4 derive the
  evidence ID (`derived_identity(job, "decision-evidence:<operation>")`). An
  exact retry reuses the reserved clocks. A retry whose launch facts differ (for
  example a new holder after restart) is `journal_conflict` and launches nothing.
- Decision 36: change keys are `uuid5(jobId, operation)`: a decision job has one
  generation, so each operation happens at most once per job.

WP5 (K4 for W2 checkpoints) implementation decision 40, by coordinator direction:

- Decision 40: a W2 checkpoint's state removal is published and joined like a
  ticket 31 one.
  - Schema: migration `v0080_session_changes` is amended (it is unreleased and
    in this PR), with no new migration. The foreign key
    `recovery_worker_checkpoint_removals_checkpoint_id_fkey` becomes the insert
    trigger `worker_checkpoint_creation`. The marker must name exactly one
    creation: a ticket 31 `recovery_worker_checkpoints` row, or one published
    `checkpoint_saved` session change. It may not name both
    (`worker_checkpoint_creation_conflict`), and a pending W2 creation is
    refused (`worker_checkpoint_creation_required`). The marker stays immutable.
    Statement triggers refuse `TRUNCATE` of the marker table and of both
    creation tables (`captured_worker_checkpoint_retained`), which the foreign
    key used to block. No exported columns change. The backup v80
    classification and the restore table-set map stay as they are, and the
    marker stays local relay state.
  - Types: `CheckpointState` gains optional `providerAgentId` and `stateBytes`,
    omitted when unset. They are set together, and
    `chargedBytes == 8192 + stateBytes` (decision 29). The W2 producer
    (`ExecutionRecovery._continued_checkpoint`) binds both. A W2 state without
    them never joins, so its removal stays pending (fail closed).
  - Joins: `WorkerCheckpointStateRemovedCapsule.matches_saved` has the same
    exactness as `matches_creation`: agent, checkpoint, job, state digest,
    original `deleteBy` and `payloadBytesReclaimed == stateBytes`. The
    custodian (`_checkpoint_removal_parent`) and the restore reader count both
    creation kinds through `checkpoint_creation_id` and require exactly one.
    Both also require the same producer and a W2 creation signed by the
    removal's agent. Decision 20's `consumptionRecordHash` rule is unchanged.
  - Source: `publish_checkpoint` publishes a W2 creation through its session
    change (key `uuid5(checkpointId, "checkpoint_saved")`), from the retained
    relay only. The removal publisher selects ticket 31 and W2 candidates
    together. A W2 removal is built only from the signed `CheckpointState` and
    the SQL removal proof, and it must be signed by the profile's agent.

Installed-run decisions (coordinator run of the Docker cases), from 50:

- Decision 50: with capture enrolled, the I2 restart sweep runs only under a live
  captured coordinator lease. `WorkerStore._interrupt_batch` fences first, and a
  fresh runtime gets its lease only by publishing `coordinator_fenced` through
  custody. A runtime started while custody is down stays ready but sweeps
  nothing, and the stale channel stays active and held until custody returns.
  "Mandatory during custody outage" applies to a runtime that already holds the
  lease. Reason: the fence prevents two writers, and a sweep without it could
  revoke a live holder's channel. This answers WP1's open question. The
  installed custody-loss case loses custody at the sweep's own reservation (the
  fixture fault `session_reserve_exit`).
- Decision 51: installed continuation cases run every source step in the
  service container through the installed supervisor driver
  (`tools/recovery_session_continuation_fixture.py`, which reuses the ticket 31
  driver prelude). The host-side `worker_harness` is not used for captured
  continuations. Reason: only the registered source UID in that container
  holds the producer profile and the custody socket. Handing the host either
  one would bypass the custody separation that the cases are meant to prove.
  This answers WP2's open question.

Code review decisions (`reviews/47-code-review.md`), from 52:

- Decision 52 (review C-1): an exact retry after interrupted owning SQL may
  find its change key already reserved with a plan whose only difference is
  the agent-wide `work_capacity` counters (`before.capacity` or K1's
  `continuation.beforeCapacity`), because other jobs moved them meanwhile.
  `SessionCapture.prepare` then reads the retained transaction and reuses its
  plan and intent receipt, only if the transaction is still pending, has no
  proposal, and equals the new plan in every other field. The job, session,
  task and chain facts are job-local and must hold exactly; any other
  difference stays `journal_conflict` (an ordinary change is refused, a
  mandatory one records its gap). `save` then records the retained plan's
  counters plus this attempt's own capacity delta (after minus the counters
  observed under the owner lock), and `validate_completion` checks that delta
  against the operation rule, so an interruption still moves nothing and a
  stop still releases exactly one hold. The recorded counters are those the
  intent observed with this change applied; they don't claim the current
  aggregate, and nothing chains capacity between records. Reason: this keeps
  exact-retry identity (one key, one intent per transition) without a sticky
  gap or a permanent 409 caused by unrelated jobs. Rebinding to job-local
  facts only would change every job-channel binding.
- Decision 53 (review C-3): `CheckpointState` gains an optional
  `handlerSha256`, omitted when unset, so earlier canonical bytes are
  unchanged. The W2 producer binds the handler registration digest it saved
  under (`CheckpointSnapshot.handler_sha256`, the same digest a ticket 31
  creation binds). `checkpoint_creation` reports it for a W2 creation, and
  K1 (`CheckpointLaunch.continuation`) requires a handler digest from both
  creation kinds and refuses `checkpoint_incompatible` when it is missing or
  differs from the current registration. Ticket 31 behaviour is unchanged
  (its creation always binds the digest). Inherited limits are not added:
  ticket 31's K1 checks only the handler digest; ticket 31 checks inherited
  limits at checkpoint creation, which W2 doesn't change.

Installed-run defect decision (coordinator direction), from 54:

- Decision 54: every session-change transaction that charges storage binds a
  quota owner before its relay charge: the reserved session intent
  (`transactionId`, `bindingSha256`), as `bind_change_quota` already did for
  continued jobs. `SessionCapture.save` binds it before its charge
  (`bind_session_quota`), so every caller is covered. D2/D4
  (`_close_stopped`), D3 (`_close_lost`) and I1/I2 (`_complete_interruption`)
  also bind it explicitly. Binding is first-wins per SQL transaction, so D1,
  K1 and W2 keep their existing owners, and an interruption page is owned by
  its first captured change. An unresolved mandatory change (no receipt)
  charges and binds nothing; its session gap is the only record.
  - Reason: with `capture_provider_accounting` and session capture both
    active, an ordinary close's charge had no owner and failed with
    `journal_capture_pending`. D2 always degraded to D3, whose safety charge
    then left a quota gap, and the commit raised: the slot stayed occupied
    and the consumer got `deny`. D4 used the same path, and I1/I2 left a
    quota gap on every page.
  - Mandatory paths keep `safety`: D3 and I1/I2 charge as safety, so with an
    owner their quota change is reserved as a mandatory accounting change,
    and when accounting custody is down it records a quota gap instead of
    refusing. The restriction always commits; `RuntimePool.begin` then raises
    `journal_capture_pending` after commit and the quota gap keeps the proof
    pending. The ownerless safety branch is not used: it can never be
    reserved or published, so it would turn every captured interruption into
    a permanent quota gap.
  - The I2 sweep absorbs that post-commit fault only after a fresh read
    shows every selected channel of the page revoked (the page committed),
    so one quota outage doesn't stop the sweep or later pages. A fault with
    any selected channel still active is re-raised (fail closed). The D3
    close still surfaces it to the consumer as a failure, which is already a
    deny.

## Work packages

WP0 must land first. WP1–WP4 can then run in parallel.

| WP | Rows | Files | Conflicts |
| --- | --- | --- | --- |
| WP0 foundation | Types for every state kind; `SessionCapture`; `job_root`; migration v0080 and backup v80; custodian and journal registration; operator grants; `store.session` wiring; capture unit tests | new `recovery_session_change_types.py`, new `recovery_session_changes.py`, new `migrations/versions/v0080_session_changes.py`, new `control_backup_v80.py`, `recovery_journal.py`, `recovery_journal_custodian.py`, `operator.py`, `store.py`, `recovery_worker_launch.py` (helper only), `tests/test_session_capture.py` | All later packages depend on it. The only package that adds a migration. |
| WP1 interruption | I1, I2, I3, I5, I6, W6 | `workers.py` (`interrupted`, `poll`, the `run_prepared` except paths, the `return_pending` except path), `cancellation.py` (`settle_pending` guard), new tests | `workers.py` is shared with WP2, but in different functions. |
| WP2 continuation and continued-job chain | K1, K2, W1, W2, W3, W4, W5, I4 | `recovery.py` (`CheckpointLaunch`, `continue_checkpoint`, `_checkpoint`, `_reconcile_stopped`), `workers.py` (`_prepare` recovery branch, `_replace_session`, `_finish`, `_return_pending`), `recovery_worker_session.py`, `recovery_worker_stop.py`, `recovery_worker_checkpoint.py` (creation path only), `recovery_worker_launch.py` (`require_launch_publication` root lookup), new tests | This is the critical path. It conflicts with WP1 in `workers.py` and with WP4 in `recovery_worker_checkpoint.py`. Its W tests need K1. |
| WP3 decision jobs | D1, D2, D3, D4, D5 | `decisions.py`, new tests (`tests/test_session_capture_decisions.py`, Postgres integration gated by an environment flag) | None beyond WP0. |
| WP4 checkpoint lifecycle | K3, K4, K5 | `recovery_worker_checkpoint.py` (removal functions only), `retention.py` only if a guard is needed, new tests | It conflicts with WP2 in `recovery_worker_checkpoint.py`. K4 tests for continued-job checkpoints need W2 and K1. |

## WP0 API

WP0 landed the foundation on `claude/47-wp0`. WP1–WP4 use only the names
below. They don't add migrations, record kinds or custodian rules.

### Types (`recovery_session_change_types.py`)

- `SessionOperation` and `SESSION_OPERATIONS[op] = (family, kind, rule,
  requires_before, scopes, root_rule)`:

  | Operation | Rows | Family | Rule | Before | Root |
  | --- | --- | --- | --- | --- | --- |
  | `job_continued` | K1 | `worker_jobs` | ordinary | none | is the root |
  | `session_replaced` | W1 | `worker_jobs` | ordinary | job | `job_continued` |
  | `checkpoint_saved` | W2 | `worker_checkpoints` | ordinary | none | `job_continued` |
  | `job_finished` | W3 | `worker_jobs` | ordinary | job | `job_continued` |
  | `job_returned` | W4 | `worker_jobs` | ordinary | job | `job_continued` |
  | `job_stop_reconciled` | W5 | `worker_jobs` | ordinary | job | `job_continued` |
  | `job_interrupted` | I1–I3 | `worker_jobs` | mandatory | job | launch or `job_continued` |
  | `decision_prepared` | D1 | `decision_jobs` | ordinary | none | is the root |
  | `decision_closed` | D2 | `decision_jobs` | ordinary | decision job | `decision_prepared` |
  | `decision_lost` | D3 | `decision_jobs` | mandatory | decision job | `decision_prepared` |
  | `decision_reconciled` | D4 | `decision_jobs` | ordinary | decision job | `decision_prepared` |

- State kinds, all closed (`extra="forbid"`, strict, frozen):
  `JobChannelState` (subject `jobId`), `CheckpointState` (subject
  `checkpointId`) and `DecisionJobState` (subject `jobId`). Helper facts:
  `CapacityFacts`, `StopEvidenceFacts`, `JobRootLink(origin, state,
  recordHash)` and `ContinuationFacts` (decision 10).
- `SessionChangePlan(operation, changeId, subjectId, mandatory, root,
  parentHash, continuation, before, proposal)`. Owners don't build plans
  directly; `SessionCapture.prepare` builds them.
- `derived_identity(owner: str | UUID, label: str) -> UUID` returns a stable
  UUIDv5 relabelled as version 4. Use it for every new deterministic job,
  session, result or checkpoint ID, because entity IDs must be UUIDv4. Change
  keys (`key`) may be plain `uuid5(...)`.

### Capture (`store.session: SessionCapture`)

- `active(connection) -> bool`
- `prepare(connection, operation, subject: UUID, key: UUID, before, *, root=None,
  parent_hash=None, continuation=None, proposal=None, deadline=None) ->
  PreparedSession | None`. `None` means capture is inactive, so keep the legacy
  behaviour. The mandatory flag comes from the operation. An ordinary change
  raises during custody loss, while its row is pending or gapped, at
  `MAX_PENDING_RELAYS`, or without the work enrollment. A mandatory change
  returns an unresolved preparation instead.
- `save(connection, prepared, after) -> None`, in the same owning
  transaction. It validates `after` even for a gap.
- `publish(key: UUID, *, deadline=None) -> None`, after commit and before
  acknowledgement, returning a channel, or dispatching.
- `publish_scope(family, subject)`, `publish_due()` (the server loop calls it),
  `require(connection, family, subject)`, `require_change(connection, key, *,
  required=False)`, `require_history(connection, [(family, subject), ...])`,
  `latest_state(connection, family, subject)`, `pending(connection, family,
  subject)` and `relays(connection, family, subject) -> list[SessionRelay]`.
- `chain(connection, "worker_jobs" | "decision_jobs", job) -> JobChain | None`
  resolves a chain rooted by K1 or D1. WP3 uses it for D2–D4.
- `JobChain(root, head_hash, head_generation)` has `.published`, `.link() ->
  (root, parentHash)` for `prepare(root=..., parent_hash=...)`, and
  `.require_published()`. That raises `worker_launch_capture_required` for an
  uncaptured job and `journal_capture_pending` otherwise.

### Job root (`recovery_worker_launch.py`)

- `job_root(store, connection, job_id: UUID) -> JobChain` (decision 3). A
  first job is rooted by ticket 31's launch. Its head is the latest of the
  launch, the ticket 31 replacements and later session changes. A continued
  job is rooted by K1. A job with neither is `uncaptured`. Both roots is
  `worker_launch_evidence_conflict`.

### Rules the types enforce on owners

- A `stopped` job or decision job needs `stopEvidence` for the same
  generation. A decision job's evidence also needs `workerInstanceSha256`.
  Interruption, expiry and revocation never produce `stopped`.
- `job_interrupted` keeps capacity, `sessionId`, generation and issue clock.
  It sets `lost`/`revoked`, `recovering`, `unknown` and moves cancellation
  `requested` to `unconfirmed`. With a published root it needs `parentHash`.
  With a `pending` or `uncaptured` root it must have none (I3).
- `job_finished` and `job_returned` release exactly one running and one return
  hold. `job_returned` also returns one pending place. `job_stop_reconciled`
  starts from `lost`/`revoked` and returns zero or one pending places.
- Once set, `revokedAt` and `stopEvidence` never change. **WP3:**
  `DecisionStore._close` currently rewrites `revokedAt` when D4 reconciles a
  lost job. D4 must keep the original clock or `save` refuses it.
- K1: `after.attemptId == continuation.attemptId`, generation is the previous
  one plus 1, `expiresAt == continuation.completeBy <= previousCompleteBy`,
  capacity moves pending to running and return, and the job ID is new.
- D2 during custody loss: prepare `decision_lost` instead (decision 8).

### W6 answer (open risk)

The custodian doesn't authenticate a capsule's before-job or before-task
digest against the previous after-state. `validate_worker_session_parent`
(`recovery_journal.py:2379-2407`) and `validate_worker_stop_parent`
(`recovery_journal.py:3802-3849`) compare the parent record hashes, the
generation, the session ID, its issue clock and the session digest
(`beforeSessionSha256`/`activeSessionSha256` against the previous
`afterSessionSha256` or `initialSessionSha256`). They never compare
`beforeJobSha256` or `beforeTaskSha256`. The custodian calls them from
`_stop_parent` (`recovery_journal_custodian.py:3007`) and `_session_parent`
(`recovery_journal_custodian.py:3054`). W6 changes only the job JSON (`state`,
`updatedAt`) and the task, not the session (`workers.py:921-929`). The session
chain therefore stays continuous across W6, and the job and task before
digests are bound only by the producer's signature. Decision 9's "the next
capsule's before digest matches the running row" is a source-side check that
WP1/WP2 tests must assert. The custodian doesn't enforce it.

## Exit

Every scope stays uncovered. `coverageScopes` stays empty and restored work stays
quarantined.
