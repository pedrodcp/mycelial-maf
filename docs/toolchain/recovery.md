# Interrupted execution recovery

Ticket: [18 — Recover interrupted execution safely](../../.scratch/framework-implementation/issues/18-execution-reconciliation-and-checkpoints.md).

Recovery never starts by calling a capability again. Runtime restart revokes stale
sessions and retains the original job's running and return reservations. Missing
launcher records, lost contact and a missing external response leave execution or
effects unknown. Owner task/capacity reads retain those separate observations.

## Installed compatibility boundaries

`ExecutionRecovery` defaults to denying mutation. The explicit installed
compatibility harness enables trusted supervisor and original-destination adapter
observations; there is no worker/peer/owner HTTP endpoint for supplying evidence.
Installing a handler or passing a structurally valid JSON record grants no such
authority. Production operators must not expose these harness constructors or
accept peer/worker data as trusted adapter observations.

- `checkpoint(session, state, profile)` validates bounded state in an isolated
  schema helper and persists it with the exact task, operation, handler, input
  digest and complete action-ledger fingerprint. Payload retention ends with the
  original input's retention bound. The installed `CheckpointProfile` pins the
  handler and checkpoint schema; only reviewed handlers which implement this
  recovery ABI may receive a profile. A schema alone cannot establish the
  semantics of arbitrary application state.
- `reconcile_stopped(original_job_id, observation)` accepts an installed
  supervisor's positively bound stop/never-started observation for a lost job.
  It returns an open task to its reserved pending place exactly once. An unknown
  observation cannot release capacity. An adapter must query/close the original
  launcher job using its authenticated stable identity, never infer stopping
  from a timeout or an absent record.
- `reconcile_action` records an installed adapter's authoritative observation of
  the original action at its original destination/principal scope. The original
  adapter, parameters digest, action identity, dispatch claim and evidence
  references must match. It never calls the business action again. Broker
  responses remain intact beside the new immutable reconciliation receipt.
- `continue_checkpoint` rechecks retained state, ledger integrity, handler and
  contract compatibility, original-job stop evidence, live membership, current
  policy, capacity and time bounds. An atomic transaction consumes the checkpoint,
  archives the old closed job and creates a new stable job/session. It preserves
  the attempt ID, original input, cumulative accounting and completion bound,
  increments generation and never reopens the old job. Old sessions remain fenced.

The worker's `JobChannel.input` remains its application input.
`JobChannel.resuming` and `JobChannel.checkpoint` expose the separately validated
resume state through the new `checkpoint_input` frame. Neither the state nor the
frame grants protected-action authority. Deploy matching runtime, SDK and worker
images before enabling a checkpoint profile. Ordinary input frames are unchanged.
Checkpoint capture and continuation are explicit compatibility calls in this
slice; automatic worker checkpoint/yield messages and automatic recovery drivers
are not enabled. Interrupted production jobs stay blocked until a trusted adapter
can establish the required evidence.

Every previously dispatched action must have a known authoritative effect before
checkpoint continuation. Altered/missing payload, changed ledger, incompatible
schema/handler, expired input or unknown old-worker stopping blocks continuation.
Reconciliation after the checkpoint which changes its ledger invalidates it;
there is no mechanism for silently blessing stale state.

## Owner inspection and repeated execution

`WorkerClient.recovery(task_id)` and `mycelial task recovery` read the latest
persisted `RecoveryDecision` using current `owner:records:read` authority. A task
identifier or a peer token is insufficient. A task with no recovery decision
returns 404; task and capacity reads still expose its actual uncertainty. A prior
continuation decision is historical evidence, never a current execution permit.
Task `externalEffectState` is `unknown` while any dispatched action lacks trusted
reconciliation, `confirmed_applied` when reconciliation confirms an effect and no
other action is unresolved, and `none` when no possible applied effect remains.
It does not imply rollback or remote child stopping.

`WorkRequester.retry` is a separate installed compatibility seam for repeated
execution. It requires the expected old request identity and current operation
scope; ordinary request admission obtains a fresh request ID/unit and any fresh
approval. It preserves the operation and original work deadline. Another provider must advertise equivalent
name/version and schemas with repeat-safe declarations on both sides; conditional
checks are scoped to the original exact contract and cannot transfer to another
provider.
A new acceptance/input window is clamped within that original completion bound;
renewing either never renews completion authority. It supports the same configured
provider or another eligible provider without resetting the distinct-provider
count, request count or execution-attempt count. Counts survive restart. Dispatch
claims conservatively charge a possible execution attempt until an authoritative
decline proves this request was not accepted; shared goal units stay charged. Unknown old work and root
concurrency reservations remain held.

Declared `repeat_safe` supplies safety, not permission. Conditional retries also
need an installed exact request/contract-bound `RetryCheck` within its expiry;
no-automatic-repeat contracts remain blocked. The owner limit on additional
execution attempts and current work-request policy are enforced independently.
Backoff uses the current owner base/cap. A lower active limit cannot erase usage.
Missing source/contract data, stale policy or unavailable authority blocks sending.
Replans cannot replace an existing operation's scope identity to reset counters.
The planner/delegation tickets own eventual production callers.

## Rollout and qualification limits

Stop dispatch, apply migration `0013_recovery` with the operator role, apply the
explicit runtime grants and deploy matching runtime/SDK/launcher/worker images.
Runtime roles gain only the needed select/insert/update privileges; history,
reconciliation receipts and recovery decisions have no update/delete grant.
Preserve checkpoints, history, action ledgers, allocations and capacity records.
Schema downgrade is refused. Rollback needs a recovery-aware build: an older
runtime cannot correctly handle a task which has already continued through a new
job. Do not erase the new job or its history to make an old runtime accept it.

Local component results and exact commands live in the ticket Answer and
[PR evidence](../../.scratch/framework-implementation/18-pr.md). These do not
establish distributed recovery, full rootless deployment, workload, soak or
release qualification. Delegation, planning, artifact transport and retention
cleanup retain their owning tickets. No GitHub Actions or paid hosts are used.
