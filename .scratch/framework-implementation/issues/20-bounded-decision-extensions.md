# 20: Run approved decision extensions safely

Type: task
Status: ready-for-agent
Blocked by: 15
Milestone: M3
Execution: Claimed on `codex/20-bounded-decision-extensions`; implementation in progress.
Updated: 2026-11-10

**What to build:** An owner can activate installed decision extensions whose bounded typed output informs policy or planning without acquiring work-action authority.

## Acceptance criteria

- [ ] Support installed decision roles for custom policy checks, planner/adapter translation, validators and rankers through the same isolated job/session machinery.
- [ ] Enforce each framework-fixed output schema in addition to any tighter application schema; permissive owner schemas cannot promote invalid results into trusted decisions.
- [ ] Decision workers receive no protected action scope, arbitrary sockets, secret handles resolved to values or credentials; action frames and stale sessions are rejected.
- [ ] Bound time, resources, output and attempts; custom-check errors/timeouts deny, while other roles retain their defined error/unverified outcomes.
- [ ] Activation pins code/profile/definition identity and revocation blocks fresh use; untrusted text cannot modify tool authority, policy or installed code.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A18, A52, A53, A62, A64, A65, A74, A75. This ticket contributes its stated slice of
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

- 2026-11-10: Claimed from integrated `develop` at `0b6aea0`. User approves explicit adapter/ranker roles and versioned fixed output profile, at installed decision execution/activation and Linux launcher compatibility seams. Stop at PR creation. No hosted Actions.
