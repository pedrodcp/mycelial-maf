# 21: Plan structured goals through approved methods

Type: task
Status: ready-for-agent
Blocked by: 18, 19, 20
Milestone: M4
Execution: Claimed on codex/21-structured-goal-planning from develop cefbad9.
Updated: 2026-11-10

**What to build:** A structured developer-defined goal produces one bounded executable plan using approved hierarchical methods and permitted capability tasks.

## Acceptance criteria

- [ ] Register and explicitly activate goal types/methods with conditions, satisfaction requirements, deterministic method preferences and immutable identities; support opting out/replacing the built-in strategy.
- [ ] Expand hierarchical methods within the selected step/depth/parallelism limits, reject cycles/duplicate steps/invalid or overlapping bindings, and validate dataflow dependencies.
- [ ] Try only approved applicable alternatives within revision/request limits; missing methods/evidence records an obstacle rather than inventing a procedure.
- [ ] Coordinate one active plan revision per goal and parallel independent steps/goals within owner capacity; resolve exact contracts only through current eligible discovery.
- [ ] Dispatch rechecks all execution authorities and waits for required validation outcomes; plan-task completion alone cannot satisfy a goal or make unverified evidence sufficient.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A11, A22, A23, A29, A46. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M4: Goals and events](../../framework/issues/05-goals-and-events.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-10: Claimed after GitHub confirmed dependencies 18–20 merged. User authorised recommended boundaries and stopping at PR creation. Test seams: owner definition activation and plan inspection API/SDK/CLI; installed bounded hierarchical planner; PostgreSQL planning/dispatch authority harness using existing WorkRequester. These cover graph/dataflow denials, immutable activation, budgets, races, restart and validation gating. Automatic event reassessment/outcomes remain tickets 22–24; no release qualification is claimed. Review base: cefbad9.

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
