# 56: Stage received artifacts into restricted worker /input

Type: task
Status: ready-for-agent
Blocked by: 55
Milestone: M5
Execution: Not started.
Updated: 2026-11-18

**What to build:** The restricted-profile half of
[ticket 55](55-worker-artifact-input.md). The runtime uploads verified received
bytes to the launcher over its mTLS API. The launcher stages them read-only in
the container's existing `/input` mount, and `JobChannel.artifact(ref)` works
unchanged inside restricted workers.

## Acceptance criteria

- [ ] A bounded launcher upload API, authenticated by the per-agent mTLS identity and bound to the exact job ID and generation, accepts each listed content-bearing `inputRef` as a digest-verified stream within the job's budget. It accepts no remote paths or URLs. The launcher's current refusal of non-empty `inputRefs` is replaced by this verified path.
- [ ] Bytes land read-only in `/input` beside the existing staged JSON, under launcher-generated names and a manifest that `JobChannel.artifact` reads. The container gains no new mount, capability or network access.
- [ ] Per-job (`maxInputBytes` ≤ 64 MiB) and per-agent (`concurrentTransfers × 64 MiB`) launcher-side budgets go through launcher disk admission. Staged input is removed on every exit path and in launcher reconciliation.
- [ ] Remove `restricted_artifact_input_unavailable` from `WorkerStore` prepare and from the restricted `JobChannel`.
- [ ] Qualify on the Linux VM with the rootless engine. Cover denial (wrong job or generation, digest mismatch, oversize, unauthenticated), launcher restart and abandoned uploads, and a hostile handler that cannot write or escape `/input`. Record exact commands, configuration and results.

## Design basis

- [Worker artifact-input proposal](../33-artifact-input-proposal.md), Option A (approved 2026-11-18).
- [Restricted Linux workers](15-restricted-linux-workers.md) and [restricted worker guide](../../../docs/toolchain/restricted-workers.md).

## Comments

- 2026-11-18: Split from ticket 55 at the user's direction. Restricted qualification needs the rootless-engine Linux VM, which is unavailable in the local development environment.
