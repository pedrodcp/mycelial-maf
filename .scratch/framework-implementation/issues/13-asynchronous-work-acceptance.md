# 13: Accept bounded asynchronous work

Type: task
Status: ready-for-agent
Blocked by: 11, 12
Milestone: M2
Execution: Claimed on `codex/13-asynchronous-work-acceptance` after merged tickets 11 and 12.
Updated: 2026-11-07

**What to build:** A requester discovers an exact contract, receives an explicit acceptance or decline, and inspects an accepted task awaiting authorised input or execution capacity.

## Acceptance criteria

- [ ] Require exact immutable contract identity and request allocation/claim, apply current receiving-owner rules, and persist acceptance before exposing a task ID.
- [ ] Send only permitted decision metadata by default; inline input needs explicit permission, and later input transfer independently checks disclosure, membership, content schema and current authority.
- [ ] Expose structured safe decline reasons and bounded search for another eligible participant; retry advice cannot override retry safety, operation-level counters, deadlines or allowances.
- [ ] Enforce distinct acceptance, input-delivery and overall work deadlines; reject late acceptance/input and retain uncertain acceptance after lost replies without unsafe replacement.
- [ ] Admission atomically bounds pending tasks, including input/approval/capacity waits; full queues decline as busy and waiting tasks cannot execute or refresh their original deadline.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A01, A03, A36, A40, A41, A42, A43, A44, A49, A80. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M2: Collaboration and approvals](../../framework/issues/03-collaboration-and-approvals.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-07: Ticket 12 merged as PR #13 (`f2f3302`); ticket 11 merged as PR #12.
  User confirmed public HTTP/SDK/CLI and real PostgreSQL/Keycloak compatibility
  test seams, local validation without Actions, and green-validation squash merges.
- 2026-11-07: User approved an optional default-denied `allowInlineInput` owner
  policy flag, checked by the sender and every original authority in addition
  to sharing rules. Later input remains independently authorized. Worker execution
  remains ticket 14; this ticket never starts a capability worker.
