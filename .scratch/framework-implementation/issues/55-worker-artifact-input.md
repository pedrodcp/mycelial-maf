# 55: Stage received artifacts as read-only worker input

Type: task
Status: ready-for-agent
Blocked by: 54
Milestone: M5
Execution: Trusted-process staging implemented and component-validated; restricted staging split to ticket 56 (see Answer).
Updated: 2026-11-18

**What to build:** Option A from the [proposal](../33-artifact-input-proposal.md).
Before launch, the runtime stages a task's verified received artifact into the
job's read-only input. A handler reads it through `channel.artifact(ref)`.

## Acceptance criteria

- [x] `WorkerStore.prepare` resolves the task input's `artifactRef` to the task-bound received object (54). Inside the existing dispatch transaction it checks task binding, digest, size against the contract `maxInputBytes`, retention, live authority and deadline. It then records the exact content-bearing `inputRefs` on the job.
- [x] (trusted-process; restricted → [56](56-restricted-artifact-input.md)) Verified bytes are copied into job staging as read-only: the job directory for trusted-process workers, the existing read-only `/input` mount for restricted workers. Handlers never see a path. The SDK exposes only `JobChannel.artifact(ref)`, which returns a read-only binary stream for refs listed on the job; any other ref is refused.
- [x] Budgets: a separate per-job artifact-input budget equal to the contract `maxInputBytes` (at most 64 MiB), and a per-agent budget of `concurrentTransfers × 64 MiB`. Both are reserved through disk admission, separately from the 16 MiB JSON staging allowance.
- [x] Staged copies are removed on every exit path: completion, failure, stop, expiry, lost runtime and reconciliation. A checkpoint resume restages only while the received object is still within the task deadline.
- [ ] (trusted-process done; restricted → 56) Verify denial (wrong task, changed digest, expired, revoked before launch, oversize), the fault/restart cleanup cases, and both worker profiles. Record exact commands, configuration and results without claiming later gates.

## Design basis

- [Worker artifact-input proposal](../33-artifact-input-proposal.md), with decisions 1–4 approved on 2026-11-18.
- [Trusted-process workers](14-trusted-process-workers.md) and [restricted Linux workers](15-restricted-linux-workers.md).

## Comments

- 2026-11-18: Created at the user's direction. Option B (channel streaming) remains a possible later extension for larger inputs or mid-read revocation.
- 2026-11-18: The user chose to split restricted staging into ticket 56. Implemented trusted-process staging on `claude/55-worker-artifact-input`.

## Answer

Trusted-process staging: `WorkerStore(received=..., staging_root=...)`,
`TrustedProcess(staging_root)`, `StagingBudget` and `JobChannel.artifact`
([guide](../../../docs/toolchain/workers.md#staged-artifact-input)).

- **Prepare.** Requester-owned, digest-pinned task-input references are resolved
  to task-bound received objects in the dispatch transaction. The checks cover
  binding, digest, the size bound (64 MiB tightened by contract/request
  `maxInputBytes`), availability and expiry. The deadline is capped at the
  object's expiry, and the local references are listed on the job.
  `context()` revalidates them on every broker call.
- **Staging.** Inputs are copied through `open_for_task` (per-chunk job, binding
  and task checks) into a sealed read-only `artifacts/` beside the job's
  working directory, with a manifest. A failed copy means the worker never
  started. `JobChannel.artifact` resolves the source or local reference, refuses
  anything else, and rechecks the digest at end of stream.
- **Budgets.** Per job: the bound above. Per agent: `StagingBudget` of
  `concurrent × 64 MiB` plus a free-space check, separate from the 16 MiB JSON
  allowance.
- **Cleanup.** The job root `staging_root/<jobId>` is removed on every exit
  path. `interrupted()` sweeps roots that do not belong to an active session of
  this runtime.
- **Broker hardening.** Protected-operation content is now limited to
  `allowed_content_refs`. Previously anything in `job["inputRefs"]` qualified,
  which would have made received peer inputs forwardable.
- **Restricted.** Fails closed (`restricted_artifact_input_unavailable`) and is
  tracked in [56](56-restricted-artifact-input.md).

### Verification

- `pytest tests/test_worker_artifact_input.py`: **11 passed**, using real
  supervised worker processes. Covered:
  - reads by source and by local reference, refusal of an unstaged reference,
    and the sealed directory;
  - digest, short and long copies never start a process;
  - no staging root, a refusing copy guard, and a failing handler all clean up;
  - restricted channel refusal;
  - budget limit and release, and free-space refusal;
  - received references are not broker content.
- `MYCELIAL_RECEIVED_INTEGRATION=1 pytest tests/integration/test_received_artifacts_postgres.py`:
  **32 passed** (27 from ticket 54 plus 5 new) against TLS PostgreSQL 17.11
  with a private volume. The new cases cover:
  - a real worker reading a committed received object through the task-bound
    reader;
  - undelivered and foreign-task inputs not resolving;
  - expired inputs being refused;
  - authority revoked mid-copy, so the worker never starts;
  - `WorkerStore.interrupted()` removing a lost runtime's roots while keeping a
    live job's root, unlinking a symlink without following it, and leaving
    non-UUID entries alone.
- **Not exercised here:** the `WorkerStore.prepare`/`context`/`run_prepared`
  path end to end (resolution, deadline cap, `inputRefs` listing, restricted
  refusal, budget wiring). It needs the full Keycloak and service harness
  (`MYCELIAL_WORKER_INTEGRATION`), which is unavailable locally. That wiring is
  covered by type checks and review only, so the trusted-process criterion
  above is implemented but not end-to-end qualified.

### Acceptance mapping (partial slices only)

| ID | Evidence | Remaining |
| --- | --- | --- |
| A19 | staging denial and cleanup tests above | restricted (56), hostile isolation (37) |
| A52 | worker never starts on unverified input; broker content restriction | restricted (56), 37 |

No whole acceptance ID or later gate is claimed.
