# 21: Plan structured goals through approved methods

Type: task
Status: ready-for-agent
Blocked by: 18, 19, 20
Milestone: M4
Execution: Implemented and independently reviewed; local component qualification recorded below. Feature PR targets develop; stop at creation without merging.
Updated: 2026-11-10

**What to build:** A structured developer-defined goal produces one bounded executable plan using approved hierarchical methods and permitted capability tasks.

## Acceptance criteria

- [x] Register and explicitly activate goal types/methods with conditions, satisfaction requirements, deterministic method preferences and immutable identities; support opting out/replacing the built-in strategy.
- [x] Expand hierarchical methods within the selected step/depth/parallelism limits, reject cycles/duplicate steps/invalid or overlapping bindings, and validate dataflow dependencies.
- [x] Try only approved applicable alternatives within revision/request limits; missing methods/evidence records an obstacle rather than inventing a procedure.
- [x] Coordinate one active plan revision per goal and parallel independent steps/goals within owner capacity; resolve exact contracts only through current eligible discovery.
- [x] Dispatch rechecks all execution authorities and waits for required validation outcomes; plan-task completion alone cannot satisfy a goal or make unverified evidence sufficient.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

## Answer

Implemented on `codex/21-structured-goal-planning` from integrated ticket 20
(`cefbad9a92341ce948684837ccab641c0c5f1b02`). Application commits `7a3f53c` and
`e859556` add the installed bounded hierarchical planner, durable charged attempts,
one active plan, explicit subgoal/check barriers, fixed operation/deadline binding,
current-authority dispatch and owner API/SDK/CLI inspection. `0258bfc` corrects the
explicit composite fixture; `28504ff` adds the focused depth-denial assertion.

- Existing owner definition APIs register/activate exact immutable types, methods
  and checks. Default method preference is deterministic; an installed selection
  strategy can replace it or the planner can be disabled.
- Graphs reject cycles, duplicates, invalid/overlapping pointers, undeclared
  dependencies, mismatched root types and unapproved expansion. Scoped subgoal
  inputs and requester validation stay separate from provider completion.
- Planning/activation and owner changes share the existing authority lock.
  Failed/interrupted attempts remain charged. Deadline-guarded activation updates
  the plan and goal reference atomically; restart cannot reuse an old holder.
- Prepared steps share owner capacity across goals and reuse stable work identity.
  Current eligible discovery and the existing WorkRequester enforce contracts,
  membership, policies, disclosure, approvals, shared allocations and deadlines.
  Reconciliation remains available after pursuit stops. History-aware capacity
  release preserves older unknown execution after an unfulfilled retry.
- Apply forward migration `0016_planning` and refresh explicit grants. Constant
  bindings reside in payload storage; ledgers retain spent/uncertain identities.

Both independent review axes have **zero remaining findings**. The [review](../reviews/21-code-review.md)
records resolved defects. [Acceptance mapping](../evidence/21/acceptance-mapping.json)
contributes slices of A11/A22/A23/A29/A46 without declaring whole gates passed.
The [profile](../../../docs/contracts/v1/structured-planning.md) describes installed
trust, input/observation minimisation, storage and remaining boundaries.

Validation: native full quality **215 passed / 259 explicit integration skips**,
plus final focused planner checks **8 passed**. All **11 distinct new real Linux
component cases** have passing latest outcomes (10 PostgreSQL planning cases and
one combined independent-owner work/disclosure/subgoal/retry-history case).
The 20 selected existing goal/policy/requester regressions pass. Full Linux quality also passes **215 / 259 explicit skips**; native/Linux builds pass with matching wheel hashes and all 120 installed source/resource entries match. All four final Linux driver exit codes are zero.
Exact commands, configurations, source phases, original failures, manifests and
skipped gates are retained in [PR evidence](../21-pr.md) and
[qualification metadata](../evidence/21/qualification.json).

The small ARM64 VM could not finish the composite condition sequence within the
reference two-second planning window; it failed closed. Successful composite cases
explicitly owner-activate `plannerSeconds=10` before new goals and retain the fixed
one-second decision execution bound; work acceptance uses 90 seconds. Defaults
remain unchanged. This does not qualify reference-hardware performance.

Automatic events/reassessment and active-plan revision (22), root outcomes and
standing goals (23–24), requester validator trust selection (27), full Linux
isolation/topology/workload/soak and release gates remain pending. Synthetic
requester-evidence adapters and trusted same-user workers establish component
behaviour only. No Actions dispatched; no release qualification or merge claimed.
