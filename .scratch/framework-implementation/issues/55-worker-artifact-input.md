# 55: Stage received artifacts as read-only worker input

Type: task
Status: ready-for-agent
Blocked by: 54
Milestone: M5
Execution: Not started.
Updated: 2026-11-18

**What to build:** Option A from the [proposal](../33-artifact-input-proposal.md).
Before launch, the runtime stages a task's verified received artifact into the
job's read-only input. A handler reads it through `channel.artifact(ref)`.

## Acceptance criteria

- [ ] `WorkerStore.prepare` resolves the task input's `artifactRef` to the task-bound received object (54). Inside the existing dispatch transaction it checks task binding, digest, size against the contract `maxInputBytes`, retention, live authority and deadline. It then records the exact content-bearing `inputRefs` on the job.
- [ ] Verified bytes are copied into job staging as read-only: the job directory for trusted-process workers, the existing read-only `/input` mount for restricted workers. Handlers never see a path. The SDK exposes only `JobChannel.artifact(ref)`, which returns a read-only binary stream for refs listed on the job; any other ref is refused.
- [ ] Budgets: a separate per-job artifact-input budget equal to the contract `maxInputBytes` (at most 64 MiB), and a per-agent budget of `concurrentTransfers × 64 MiB`. Both are reserved through disk admission, separately from the 16 MiB JSON staging allowance.
- [ ] Staged copies are removed on every exit path: completion, failure, stop, expiry, lost runtime and reconciliation. A checkpoint resume restages only while the received object is still within the task deadline.
- [ ] Verify denial (wrong task, changed digest, expired, revoked before launch, oversize), the fault/restart cleanup cases, and both worker profiles. Record exact commands, configuration and results without claiming later gates.

## Design basis

- [Worker artifact-input proposal](../33-artifact-input-proposal.md), with decisions 1–4 approved on 2026-11-18.
- [Trusted-process workers](14-trusted-process-workers.md) and [restricted Linux workers](15-restricted-linux-workers.md).

## Comments

- 2026-11-18: Created at the user's direction. Option B (channel streaming) remains a possible later extension for larger inputs or mid-read revocation.
