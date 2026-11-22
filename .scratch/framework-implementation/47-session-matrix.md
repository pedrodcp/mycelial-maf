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

## Work packages

WP0 must land first. WP1–WP4 can then run in parallel.

| WP | Rows | Files | Conflicts |
| --- | --- | --- | --- |
| WP0 foundation | Types for every state kind; `SessionCapture`; `job_root`; migration v0080 and backup v80; custodian and journal registration; operator grants; `store.session` wiring; capture unit tests | new `recovery_session_change_types.py`, new `recovery_session_changes.py`, new `migrations/versions/v0080_session_changes.py`, new `control_backup_v80.py`, `recovery_journal.py`, `recovery_journal_custodian.py`, `operator.py`, `store.py`, `recovery_worker_launch.py` (helper only), `tests/test_session_capture.py` | All later packages depend on it. The only package that adds a migration. |
| WP1 interruption | I1, I2, I3, I5, I6, W6 | `workers.py` (`interrupted`, `poll`, the `run_prepared` except paths, the `return_pending` except path), `cancellation.py` (`settle_pending` guard), new tests | `workers.py` is shared with WP2, but in different functions. |
| WP2 continuation and continued-job chain | K1, K2, W1, W2, W3, W4, W5, I4 | `recovery.py` (`CheckpointLaunch`, `continue_checkpoint`, `_checkpoint`, `_reconcile_stopped`), `workers.py` (`_prepare` recovery branch, `_replace_session`, `_finish`, `_return_pending`), `recovery_worker_session.py`, `recovery_worker_stop.py`, `recovery_worker_checkpoint.py` (creation path only), `recovery_worker_launch.py` (`require_launch_publication` root lookup), new tests | This is the critical path. It conflicts with WP1 in `workers.py` and with WP4 in `recovery_worker_checkpoint.py`. Its W tests need K1. |
| WP3 decision jobs | D1, D2, D3, D4, D5 | `decisions.py`, new tests (`tests/test_session_capture_decisions.py`, Postgres integration gated by an environment flag) | None beyond WP0. |
| WP4 checkpoint lifecycle | K3, K4, K5 | `recovery_worker_checkpoint.py` (removal functions only), `retention.py` only if a guard is needed, new tests | It conflicts with WP2 in `recovery_worker_checkpoint.py`. K4 tests for continued-job checkpoints need W2 and K1. |

## Exit

Every scope stays uncovered. `coverageScopes` stays empty and restored work stays
quarantined.
