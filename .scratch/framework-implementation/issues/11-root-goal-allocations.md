# 11: Manage root-goal budgets and request allocations

Type: task
Status: ready-for-agent
Blocked by: 08
Milestone: M2
Execution: Completed in PR #12 with independent review and local Linux qualification.
Updated: 2026-11-07

**What to build:** An owner can manage a root goal and its cumulative allowances while participants obtain and claim exact request units from that goal authority.

## Acceptance criteria

- [x] Provide typed root-goal submission/inspection/control and budget commands needed before planner automation; preserve distinct lifecycle, deadline, concurrency and cumulative allowance fields.
- [x] Allocate against exact request/operation/provider/content bindings before dispatch, then require the addressed provider to verify/claim online; allocation, claim and acceptance remain separate.
- [x] Serialise final-unit races, return the same allocation after lost replies and reject same-ID changed intent; decline or uncertain delivery never refunds an issued unit.
- [x] Shared descendants cannot widen inherited limits; unavailable allocation authority blocks fresh requests, and only narrowly permitted accepted-task continuation survives achievement/suspension.
- [x] Exhaustion records a blocker and owner notification; an authorised ceiling increase preserves usage, deadlines and explicit suspension/terminal outcomes.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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


## Answer

Implemented typed owner goal submit/list/show/control/budget interfaces across
private HTTP, SDK and real MFA-backed CLI. Goal lifecycle, satisfaction, fixed
deadline, request/revision allowances and original capacity constraints remain
separate. Exact charged allocations bind goal/request/operation/provider/contract,
intent digest and deadlines. Addressed providers claim online under fresh identity
and live membership; claims and authenticated durable acceptance observations are
separate. Fixed storage reservations preserve conservative outstanding capacity.

The final unit is serialized; retries return retained state and changed intent
conflicts. Declines and unknown/failed delivery never refund usage. Unclaimed
expiry closes only never-active reservations; claimed uncertainty remains held.
Recorded accepted parents alone can obtain bounded continuation units during
suspension/achievement. Exhaustion commits an owner blocker/diagnostic notification
without overwriting protected lifecycle. Explicit ceiling increases preserve usage,
deadlines and suspended/terminal outcomes. Suspension irreversibly withdraws
unanswered root-plan claims; resume cannot reopen them or accept evidence of
post-stop admission. Cancellation/expiry close all affected unanswered scopes.

[Both review axes](../reviews/11-code-review.md) report zero residual findings at
`34d1df8fd5fa152a84a65bbed103a7c226435ef5`. Their two P1 lifecycle findings were
corrected with meaningful regressions, including a reproduced Linux failure
before the irreversible-closure fix. The [goal guide](../../../docs/toolchain/goals.md)
records semantics and explicit operator migration/runtime grants for `0008_goals`.

Frozen full local checks pass 142 tests, with 135 explicit Linux-only skips
(78.15 seconds), plus formatting/Ruff/strict mypy/import/contracts/spec and frozen
builds. All 135 distinct real Linux integration cases pass; exact suite results,
source/image/environment hashes and known-vulnerability audit are in
[qualification.json](../evidence/11/qualification.json), with
[acceptance mapping](../evidence/11/acceptance-mapping.json) and full commands in
[the PR evidence](../11-pr.md). Mac/Linux wheel hashes match. No Actions were used;
hosted checks remain unrun. A restricted-sandbox run could not bind loopback ports;
unchanged tests pass outside that sandbox.

This contributes A29/A46/A47/A48/A56/A67/A80 slices; it does not complete M2 or
release qualification. Planner/revision spending, actual worker/delegation
execution and standing-goal renewal remain assigned to later tickets. The
reference workload/soak host is still unavailable; 38–39 remain pending and 40
remains blocked on their evidence. Continue with user-authorized tickets 12–13.
