# 55: Stage received artifacts as read-only worker input

Type: task
Status: ready-for-agent
Blocked by: 54
Milestone: M5
Execution: Trusted-process closeout implemented and locally verified on `codex/55-worker-input-integration`; PR integration pending. Restricted staging remains ticket 56.
Updated: 2026-11-19

**What to build:** Option A from the [proposal](../33-artifact-input-proposal.md).
Before launch, the runtime stages a task's verified received artifact into the
job's read-only input. A handler reads it through `channel.artifact(ref)`.

## Acceptance criteria

- [x] (real authenticated service / installed dispatch seam verified) `WorkerStore.prepare` resolves the task input's `artifactRef` to the task-bound received object (54). Inside the existing dispatch transaction it checks task binding, digest, size against the contract `maxInputBytes`, retention, live authority and deadline. It then records the exact content-bearing `inputRefs` on the job.
- [x] (trusted-process; restricted → [56](56-restricted-artifact-input.md)) Verified bytes are copied into job staging as read-only: the job directory for trusted-process workers, the existing read-only `/input` mount for restricted workers. Handlers never see a path. The SDK exposes only `JobChannel.artifact(ref)`, which returns a read-only binary stream for refs listed on the job; any other ref is refused.
- [x] (in-memory budget approved by the user, see Answer) Budgets: a separate per-job artifact-input budget equal to the contract `maxInputBytes` (at most 64 MiB), and a per-agent budget of `concurrentTransfers × 64 MiB`. Both are reserved through disk admission, separately from the 16 MiB JSON staging allowance.
- [x] (trusted-process process, dispatch and checkpoint cases verified) Staged copies are removed on every exit path: completion, failure, stop, expiry, lost runtime and reconciliation. A checkpoint resume restages only while the received object is still within the task deadline.
- [x] (trusted-process verified; restricted → 56) Verify denial (wrong task, changed digest, expired, revoked before launch, oversize), the fault/restart cleanup cases, and both worker profiles. Record exact commands, configuration and results without claiming later gates.

## Design basis

- [Worker artifact-input proposal](../33-artifact-input-proposal.md), with decisions 1–4 approved on 2026-11-18.
- [Trusted-process workers](14-trusted-process-workers.md) and [restricted Linux workers](15-restricted-linux-workers.md).

## Comments

- 2026-11-19: Claimed the remaining trusted-process dispatch and lifecycle acceptance from `develop` at `10152e52f9eada3a8ae8c6adfabb4b20f406482d`. User accepts defaults and requests an unmerged PR. Test at the installed `WorkerStore.prepare/context/run_prepared` seam with real Keycloak/PostgreSQL/authority services, and at the supervised process seam for stop/expiry/cleanup and checkpoint restaging. Retain the approved in-memory staging budget and the ticket 56 restricted-profile split. Run local validation, independent Standards/Spec review and create the PR into `develop`; do not merge or start ticket 33.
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

### Initial component verification (2026-11-18)

- `pytest tests/test_worker_artifact_input.py`: **15 passed**, using real
  supervised worker processes. Covered:
  - reads by source and by local reference, including after a handler `chdir`;
  - refusal of an unstaged reference, and the sealed directory;
  - digest, short and long copies never start a process;
  - no staging root, a refusing copy guard, and a failing handler all clean up;
  - a cleanup failure does not replace a completed outcome;
  - a swapped `artifacts` symlink is never followed;
  - replaced staged bytes fail at end of stream, and malformed manifest entries
    or an unset root are refused;
  - restricted channel refusal;
  - budget limit and release, and free-space refusal;
  - received references are not broker content.
- `MYCELIAL_RECEIVED_INTEGRATION=1 pytest tests/integration/test_received_artifacts_postgres.py`:
  **33 passed** (27 from ticket 54 plus 6 new) against TLS PostgreSQL 17.11
  with a private volume. The new cases cover:
  - a real worker reading a committed object through the task-bound reader;
  - undelivered and foreign-task inputs not resolving;
  - expired inputs being refused;
  - authority revoked mid-copy, so the worker never starts;
  - the per-job bound applying to the total across two inputs;
  - `WorkerStore.interrupted()` removing a lost runtime's roots while keeping a
    live session's root and a root this process is still running; unlinking a
    symlink without following it; leaving regular files and non-UUID names
    alone; and tolerating a missing root.
- **Initial limit, superseded by the closeout below:** this component pass did
  not exercise `WorkerStore.prepare/context/run_prepared` end to end, nor
  checkpoint resume, stop and deadline-expiry cleanup. The local Linux
  Keycloak/service harness now exercises those trusted-process boundaries.

### Trusted-process integration closeout (2026-11-19)

Two real behavior reds show that authority withdrawn after the final copied
chunk, or a deadline reached during the copy, still allowed a process-creation
command. A final current-authority and original-monotonic-deadline check now
refuses immediately before `Popen`. Refusal remains `WorkerNotStarted`, with
staged files and the staging reservation released.

The new installed-harness module uses real authenticated work, original-owner
disclosure claims, the migrated received-artifact store and supervised processes.
Its eight cases cover missing inputs, exact refs and deadline caps, broker content
restrictions, contract/request bounds, budget wiring, cancellation, real expiry,
same-attempt checkpoint restaging and expired-checkpoint denial. No production
artifact-ingress route or restricted input staging is added.

| Validation | Final result |
| --- | --- |
| New Linux dispatch/lifecycle module | 8 passed / 0 skipped, 566.08 s |
| Linux received-artifact module | 33 passed / 0 skipped, 16.05 s |
| Existing Linux worker module | 8 passed / 0 skipped, 402.53 s |
| Focused Linux worker unit files | 43 passed, 27.63 s |
| Native full quality pytest portion | 391 passed / 663 explicit opt-in skips, 124.95 s |
| Linux full quality pytest portion | 391 passed / 663 explicit opt-in skips, 88.03 s |

All frozen lock, format/lint, strict mypy (457 files), import and contract checks
pass on both hosts. The 49 integration identities are distinct. The native,
Linux and service-image wheel SHA-256 values match. Standards and Spec finish
with zero actionable findings; the optional setup-duplication suggestion is fixed.

Exact commands, source phases, configuration, hashes, skips and retained failures
are in the [evidence index](../evidence/55/README.md),
[qualification record](../evidence/55/qualification.json) and
[separate review axes](../reviews/55-code-review.md). Original short-lived-fixture,
256 MiB database OOM, umask and source-copy setup failures remain explicit.
The final database fixture uses the bounded 512 MiB opt-in; default resource and
product deadline settings are unchanged. No hosted Actions were dispatched.

The user requests stopping after PR creation into `develop`, without merging or
starting ticket 33. Restricted artifact input remains 56; topology, isolation,
workload, soak and release qualification remain separate.

### Deviation (approved)

Decision 2 says both budgets are "reserved through disk admission".
`StagingBudget` is an in-process reservation plus a `statvfs` free-space check
on the staging volume. It is lost on restart, where staging is empty anyway
after the sweep, and it is reserved at run time, not inside the dispatch
transaction. The repo's durable admission (`check_disk`/`charge`) measures the
PostgreSQL node, not the runtime's local staging disk. The user's approval below
resolves this local-disk admission choice.

**2026-11-18: the user approved the in-memory budget.** No durable local-disk
admission is required.

### Review outcome

Fixed:
- the per-job bound now applies to the total;
- cleanup never raises over an outcome, and the swapped-symlink race is fixed by
  descriptor `fchmod`;
- the sweep is robust and never removes a root this process is using;
- `JobChannel.artifact` resolves its root before handler code runs and refuses
  malformed entries without leaking a descriptor;
- the digest-recheck limit is documented;
- the duplicate restricted refusal and the impossible check are removed;
- the JSON paths are named and the margin constant is shared.

Accepted:
- A storage fault during the copy is recorded as lost rather than not-started
  (conservative).
- The per-chunk copy guard takes the `storage_usage` lock, the same as the
  existing job guard. Contention is not measured here.

### Acceptance mapping (partial slices only)

| ID | Evidence | Remaining |
| --- | --- | --- |
| A19 | staging denial and cleanup tests above | restricted (56), hostile isolation (37) |
| A52 | worker never starts on unverified input; broker content restriction | restricted (56), 37 |
| A55 | real same-attempt checkpoint restaging, fixed refs/generations/deadline and expired continuation denial | other recovery slices and integrated qualification |
| A76 | received-input expiry caps dispatch/checkpoint lifetime and removes staged copies | other retention and integrated qualification |

No whole acceptance ID or later gate is claimed.
- 2026-11-18: User approved the in-process `StagingBudget` as meeting decision 2.
- 2026-11-19: Trusted-process closeout locally verified and independently reviewed. The feature branch is prepared for an unmerged PR into `develop`; no later ticket was claimed. Source and validation details are in the closeout evidence above.
