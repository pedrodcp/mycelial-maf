# 11: Manage root-goal budgets and request allocations

Type: task
Status: ready-for-agent
Blocked by: 08
Milestone: M2
Execution: Claimed on `codex/11-root-goal-allocations`.
Updated: 2026-11-07

**What to build:** An owner can manage a root goal and its cumulative allowances while participants obtain and claim exact request units from that goal authority.

## Acceptance criteria

- [ ] Provide typed root-goal submission/inspection/control and budget commands needed before planner automation; preserve distinct lifecycle, deadline, concurrency and cumulative allowance fields.
- [ ] Allocate against exact request/operation/provider/content bindings before dispatch, then require the addressed provider to verify/claim online; allocation, claim and acceptance remain separate.
- [ ] Serialise final-unit races, return the same allocation after lost replies and reject same-ID changed intent; decline or uncertain delivery never refunds an issued unit.
- [ ] Shared descendants cannot widen inherited limits; unavailable allocation authority blocks fresh requests, and only narrowly permitted accepted-task continuation survives achievement/suspension.
- [ ] Exhaustion records a blocker and owner notification; an authorised ceiling increase preserves usage, deadlines and explicit suspension/terminal outcomes.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A29, A46, A47, A48, A56, A67, A80. This ticket contributes its stated slice of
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

- 2026-11-07: Claimed after merged 08–10. User confirmed public HTTP/SDK/CLI and real PostgreSQL/Keycloak compatibility test boundaries for 11–13, local validation without Actions, and squash merges after green validation/review. Review base: `ce43a9b`.
