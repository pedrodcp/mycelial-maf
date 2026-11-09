# 14: Execute capabilities in trusted-process workers

Type: task
Status: ready-for-agent
Blocked by: 13
Milestone: M3
Execution: Integrated through PR #15 at `71c85063f721eef47abd10340b610bc2c35c8859`.
Updated: 2026-11-09

**What to build:** A developer runs an installed capability in a separate trusted-development process and retrieves its asynchronous progress/result through authorised public interfaces.

## Acceptance criteria

- [x] Dispatch only explicitly activated installed handlers with matching contract/I/O schemas and an exact job/generation/context-bound expiring session.
- [x] Use the specified bounded length-prefixed JSON frame protocol, strict sequence numbers and staged references for oversized data; invalid/stale frames fail safely.
- [x] Route protected action requests through the broker and keep credentials/database/container-control access outside job context; session replacement revokes the old generation.
- [x] Persist progress and provider execution/output-schema outcomes separately; authorised result retrieval survives requester disconnect while runtime restart identifies interrupted work.
- [x] Expose the trusted-process profile explicitly and make no equivalent Linux host-sandbox claim; execution prerequisites and expiry remain checked at dispatch.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A01, A04, A14, A25, A52, A53, A62, A80. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M3: Isolated execution](../../framework/issues/04-isolated-execution.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-09: Claimed after ticket 13 merged at `8eb7da44a4230f3c33fca448b8ed1e9e0438760f`. Validate locally without GitHub Actions, create a feature PR into `develop`, then stop without merging as requested.

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-09: Completed implementation and local qualification at `2b6f3ba`.
  Both independent review axes have zero residual findings. This run publishes
  the feature PR into `develop` and stops without merging, as requested.

- 2026-11-09: GitHub confirmed PR #15 merged at `71c85063f721eef47abd10340b610bc2c35c8859`, unblocking ticket 15.

## Answer

Implemented explicit owner activation of exact installed trusted-process handlers,
atomic single-job dispatch/capacity reservations, bound expiring sessions and
strict bounded framed channels. Private staged references enforce aggregate
storage and digest/type checks. The independent supervisor enforces the original
worker deadline. Protected actions use the current durable session and broker;
credentials stay outside the worker channel. The default operation registry is
empty; the approved real-process/PostgreSQL harness installs reviewed operations.

Owner HTTP/SDK/CLI surfaces expose retained progress and result bytes with fresh
DPoP proofs. Provider execution, output-schema checks and requester validation
remain distinct. A schema-invalid output can have completed provider execution.
Restart fences old sessions, marks interrupted work recovering/unknown, retains
uncertain capacity and never blindly launches another attempt.

Final source `2b6f3ba` passes **166 tests on each macOS and Linux** in the frozen
quality suites (174 explicit integration skips on each), plus **7/7 worker
integration cases**. The complete compatibility matrix at `c1b0300` passed all
**174 distinct real Linux integration cases**. The only final runtime delta is
input-pipe cleanup; the affected worker cohort and full quality suites were then
repeated. Baseline source/image manifests are retained. Matching frozen wheels,
dependency audit, formatting,
Ruff, strict mypy, imports and contract/spec checks pass. Both review axes report
zero residual findings. Exact commands, regressions, profiles and limits are in
[the PR description](../14-pr.md), [review](../reviews/14-code-review.md),
[qualification](../evidence/14/qualification.json),
[acceptance mapping](../evidence/14/acceptance-mapping.json) and
[worker guide](../../../docs/toolchain/workers.md). GitHub Actions were not used;
`AGENTS.md` records the validation block and `[skip ci]` workflow.

The combined trusted-development fixture's confirmed OOM was corrected with an
explicit combined process allowance. Cold-start proof consumption also exposed a
schema subprocess under the storage lock: immutable definition reads now retain
exact identity/current authority checks without repeating that subprocess.
Registration/activation and input/output schema checks remain enforced. Temporary
probes were removed; the original regressions pass without relaxed timeouts/retries.

This establishes local trusted-process component compatibility. It does not
establish restricted Linux host isolation, fair scheduling, peer artifact/result
transport, physical retention cleanup, checkpoint/distributed reconciliation,
rootless deployment, workload or release qualification. The native-login CLI result
path is wired but not separately exercised here. Ticket 15 was unblocked when PR #15 merged at `71c8506`.
