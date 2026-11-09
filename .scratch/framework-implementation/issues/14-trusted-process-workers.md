# 14: Execute capabilities in trusted-process workers

Type: task
Status: ready-for-agent
Blocked by: 13
Milestone: M3
Execution: Claimed on `codex/14-trusted-process-workers`; implementation in progress.
Updated: 2026-11-09

**What to build:** A developer runs an installed capability in a separate trusted-development process and retrieves its asynchronous progress/result through authorised public interfaces.

## Acceptance criteria

- [ ] Dispatch only explicitly activated installed handlers with matching contract/I/O schemas and an exact job/generation/context-bound expiring session.
- [ ] Use the specified bounded length-prefixed JSON frame protocol, strict sequence numbers and staged references for oversized data; invalid/stale frames fail safely.
- [ ] Route protected action requests through the broker and keep credentials/database/container-control access outside job context; session replacement revokes the old generation.
- [ ] Persist progress and provider execution/output-schema outcomes separately; authorised result retrieval survives requester disconnect while runtime restart identifies interrupted work.
- [ ] Expose the trusted-process profile explicitly and make no equivalent Linux host-sandbox claim; execution prerequisites and expiry remain checked at dispatch.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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
