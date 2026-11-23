# 38: Measure the three 50-agent workload runs

Type: task
Status: ready-for-agent
Blocked by: 35, 36, 37, 62
Milestone: M6
Updated: 2026-11-23

**What to build:** An operator can reproduce three measured 50-agent runs and assess every Q7 nominal-load, burst, latency, resource and backlog gate from complete raw evidence.

## Acceptance criteria

- [ ] Record the actual reference hardware/topology/lock/images/DB parameters and provision 50 approved agents across two logical owners within the selected aggregate execution bounds.
- [ ] Perform the specified warm-up and three independent 30-minute measurements with the exact event/request/goal/DAG/payload/burst/membership profile and deterministic execution fixture.
- [ ] Report p50/p95/p99, sample counts, actual membership amplification, errors/timeouts, legitimate declines/blockers, dispatch wait and complete task completion categories.
- [ ] Evaluate every required per-run latency/error/completion/CPU/RSS/memory/backlog gate; zero acknowledged loss, overspending, unsafe duplicate execution and forbidden disclosure is mandatory.
- [ ] Retain raw results/manifests under evidence retention; failed runs stay failed until explicit remediation and repeat qualification, and registration alone establishes no measured capacity.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A20, A84. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M6: API/CLI examples and qualification](../../framework/issues/07-qualification-and-private-preview.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-06: Pending reference hardware; user confirmed unavailable 2026-11-06. This records scope only; approved blocking edges and acceptance gates remain unchanged.

- 2026-11-23: Cannot pass until [issue 62](62-capture-relay-storage-reclaim.md) (relay storage reclaim, or a per-publisher relay bound) is resolved; see its "Blocks" note and ticket 48 matrix decision 43. Status and `Blocked by` unchanged.
- 2026-11-23: Blocked by [62](62-capture-relay-storage-reclaim.md) at its triage: permanent relay storage and the missing per-publisher bound would fail this ticket.
