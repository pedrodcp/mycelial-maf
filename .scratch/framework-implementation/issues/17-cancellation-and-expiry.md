# 17: Cancel and expire work with stopping evidence

Type: task
Status: ready-for-agent
Blocked by: 16
Milestone: M3
Execution: Implemented, independently reviewed and locally qualified; awaiting feature PR integration.
Updated: 2026-11-09

**What to build:** An authorised cancellation or reached deadline blocks fresh actions and exposes separately whether local execution, delegated work and external effects have stopped.

## Acceptance criteria

- [x] Task cancellation returns a requested outcome until trusted stopping is confirmed; already-finished and unknown outcomes remain distinct and no automatic rollback is asserted.
- [x] Block fresh affected broker actions/delegation on cancellation, expiry or security withdrawal, including queued commands racing a stop.
- [x] Enforce cooperative grace then forced stopping/inspection within the selected supervisor budget when the host/engine is reachable; the supervisor enforces deadlines while the runtime is down.
- [x] Preserve reservations when stopping cannot be confirmed and propagate cancellation to recorded children without inventing remote cessation.
- [x] Waiting for input/approval/capacity consumes the same overall deadline; expiry cannot silently refresh/restart work or reopen it on late input/results.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

## Answer

Implemented at runtime `fd233a5`, based on integrated ticket 16 / `2590cd2`.
Owner API/SDK/CLI cancellation uses the approved command/revision contract;
requester `task.cancel` messages use the recorded relationship and a durable
receipt. Intent commits before fresh broker/start/input authority is denied.
Requested, confirmed, already-finished and unknown stopping remain distinct.

Pending and prepared-but-never-launched work settle under the launch fence.
Independent trusted/restricted authority watchers stop workers even while input
or broker calls block. The restricted launcher durably closes certificate-bound
stable job IDs, including delayed/creating launches without a received session.
Only trusted exit/never-started evidence releases local capacity. Unknown local
execution retains running/return reservations across restart. Expiry keeps its
original outcome/deadline; late input/results cannot reopen work. Task reads
expose local execution, child stopping and possible external effects separately.

Both independent review axes report zero remaining findings. The three Spec
findings and one Standards concern were fixed and re-reviewed. Frozen macOS and
Linux full quality suites each pass **176 tests / 209 explicit integration
skips**, and both builds pass. **15 distinct real Linux component cases** have
passing latest outcomes; all four final cohort commands return zero. Exact
commands, configuration, initial failures, source phases and limitations are in
[the PR evidence](../17-pr.md), [qualification](../evidence/17/qualification.json),
[acceptance mapping](../evidence/17/acceptance-mapping.json) and
[review](../reviews/17-code-review.md). The
[operator guide](../../../docs/toolchain/cancellation.md) documents rollout and
rollback requirements. No Actions or paid infrastructure was used.

This completes this ticket's applicable component slice, not whole A07/A28/A43/
A54/A57/A80 or release qualification. Delegation dispatch stays unavailable until
19; there are no executable recorded children to propagate to here. Existing
child uncertainty prevents confirmation and must not be replaced by local stop
evidence. Push-style `task.report` remains unavailable; use authorised task reads.
Goal/child propagation, distributed reconciliation/checkpoint continuation,
retention and full topology/workload/soak/release gates retain their owning tickets.
Native-login CLI syntax is checked; interactive transport was not separately
exercised. Dependency locks are unchanged and no new dependency audit was run.

Publication of the feature PR into `develop` is the final step. Stop after creating
it, without merging or claiming ticket 18.
