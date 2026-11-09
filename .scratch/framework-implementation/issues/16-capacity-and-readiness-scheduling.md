# 16: Schedule work with safe capacity reservations

Type: task
Status: ready-for-agent
Blocked by: 15
Milestone: M3
Execution: In progress.
Updated: 2026-11-09

**What to build:** Ready tasks execute in owner-controlled order without exceeding local or shared capacity, including when running work must return to pending.

## Acceptance criteria

- [ ] Reserve a pending return place before each start and atomically maintain the specified pending/running/return invariants under admission/start/pause races.
- [ ] Dispatch only tasks with valid input, approvals and other current prerequisites; requesters cannot assign owner scheduling priority.
- [ ] Order by bounded owner priority ageing, readiness time and stable task ID; preserve earned credit across restart and exclude blocked/downtime credit.
- [ ] Release local running capacity only on trusted stopped/yielded evidence; unknown remote execution retains shared outstanding reservations.
- [ ] Capacity reductions drain committed reservations without preemption or discarded uncertainty, and capability/decision load cannot consume reserved stop/control capacity.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A44, A45, A57, A68, A70. This ticket contributes its stated slice of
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

- 2026-11-09: Claimed after GitHub confirmed ticket 15 merged as PR #16 at `2734651`. User approved recommended boundaries and stopping at PR creation. Seams: authenticated owner API/SDK/CLI scheduling views and controls; durable scheduler/worker compatibility interface for readiness, ageing, race/restart and trusted return accounting; real Linux execution/control-capacity harness. Fixed review base: `2734651`.
