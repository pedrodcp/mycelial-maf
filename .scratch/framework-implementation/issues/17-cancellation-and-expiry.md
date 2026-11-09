# 17: Cancel and expire work with stopping evidence

Type: task
Status: ready-for-agent
Blocked by: 16
Milestone: M3
Execution: Claimed; implementation in progress.
Updated: 2026-11-09

**What to build:** An authorised cancellation or reached deadline blocks fresh actions and exposes separately whether local execution, delegated work and external effects have stopped.

## Acceptance criteria

- [ ] Task cancellation returns a requested outcome until trusted stopping is confirmed; already-finished and unknown outcomes remain distinct and no automatic rollback is asserted.
- [ ] Block fresh affected broker actions/delegation on cancellation, expiry or security withdrawal, including queued commands racing a stop.
- [ ] Enforce cooperative grace then forced stopping/inspection within the selected supervisor budget when the host/engine is reachable; the supervisor enforces deadlines while the runtime is down.
- [ ] Preserve reservations when stopping cannot be confirmed and propagate cancellation to recorded children without inventing remote cessation.
- [ ] Waiting for input/approval/capacity consumes the same overall deadline; expiry cannot silently refresh/restart work or reopen it on late input/results.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A07, A28, A43, A54, A57, A80. This ticket contributes its stated slice of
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

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-09: Claimed from integrated ticket 16 (`2590cd2`, PR #17). User authorised the recommended API/SDK/CLI, broker/scheduler and supervisor compatibility seams. Review base: `2590cd2`. Stop after feature PR creation. Delegation execution stays gated by 19; cancellation must never infer remote stopping or rollback.
