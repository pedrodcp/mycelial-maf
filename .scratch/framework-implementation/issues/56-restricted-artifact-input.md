# 56: Stage received artifacts into restricted worker /input

Type: task
Status: done
Blocked by: 55
Milestone: M5
Updated: 2026-12-30

**What to build:** The restricted-profile half of
[ticket 55](55-worker-artifact-input.md). The runtime uploads verified received
bytes to the launcher over its mTLS API. The launcher stages them read-only in
the container's existing `/input` mount, and `JobChannel.artifact(ref)` works
unchanged inside restricted workers.

## Acceptance criteria

- [x] A bounded launcher upload API, authenticated by the per-agent mTLS identity and bound to the exact job ID and generation, accepts each listed content-bearing `inputRef` as a digest-verified stream within the job's budget. It accepts no remote paths or URLs. The launcher's current refusal of non-empty `inputRefs` is replaced by this verified path.
- [x] Bytes land read-only in `/input` beside the existing staged JSON, under launcher-generated names and a manifest that `JobChannel.artifact` reads. The container gains no new mount, capability or network access.
- [x] Per-job (`maxInputBytes` ≤ 64 MiB) and per-agent (`concurrentTransfers × 64 MiB`) launcher-side budgets go through launcher disk admission. Staged input is removed on every exit path and in launcher reconciliation.
- [x] Remove `restricted_artifact_input_unavailable` from `WorkerStore` prepare and from the restricted `JobChannel`.
- [x] Qualify on the Linux VM with the rootless engine. Cover denial (wrong job or generation, digest mismatch, oversize, unauthenticated), launcher restart and abandoned uploads, and a hostile handler that cannot write or escape `/input`. Record exact commands, configuration and results.

## Design basis

- [Worker artifact-input proposal](../33-artifact-input-proposal.md), Option A (approved 2026-11-18).
- [Restricted Linux workers](15-restricted-linux-workers.md) and [restricted worker guide](../../../docs/toolchain/restricted-workers.md).

## Answer

PR: [#148](https://github.com/pedrodcp/mycelial-maf/pull/148)

The agent sends the bytes to the launcher with `/v1/stage` and `/v1/upload` before `/v1/launch`
([guide](../../../docs/toolchain/restricted-workers.md#received-artifact-input)). The code is in
`src/mycelial/launcher_inputs.py`, `launcher_jobs.py` and `launcher_http.py`.

- The launcher binds the bytes to the certificate, the complete job and its generation, and
  checks the length and the digest itself. Launch turns the staged directory into the job's
  directory in one step.
- The files are in `/input/artifacts`, in the existing read-only mount.
- `concurrent_transfers` in the launcher configuration (default 2) sets the budget of each agent.
- A failed, closed or late upload is removed and never continues. After a launch the bytes are
  removed when the engine reports that the container stopped.

The qualification ran on a GitHub Linux machine with a rootless engine, not on the VM that the
criterion names. Tests, commands, results and limits: [56-validation.md](../56-validation.md).

## Comments

- 2026-11-18: Split from ticket 55 at the user's direction. Restricted qualification needs the rootless-engine Linux VM, which is unavailable in the local development environment.
