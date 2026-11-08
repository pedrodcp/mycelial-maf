# 13: Accept bounded asynchronous work

Type: task
Status: ready-for-agent
Blocked by: 11, 12
Milestone: M2
Execution: Complete; locally qualified and independently reviewed for PR #14 into `develop`.
Updated: 2026-11-08

**What to build:** A requester discovers an exact contract, receives an explicit acceptance or decline, and inspects an accepted task awaiting authorised input or execution capacity.

## Acceptance criteria

- [x] Require exact immutable contract identity and request allocation/claim, apply current receiving-owner rules, and persist acceptance before exposing a task ID.
- [x] Send only permitted decision metadata by default; inline input needs explicit permission, and later input transfer independently checks disclosure, membership, content schema and current authority.
- [x] Expose structured safe decline reasons and bounded search for another eligible participant; retry advice cannot override retry safety, operation-level counters, deadlines or allowances.
- [x] Enforce distinct acceptance, input-delivery and overall work deadlines; reject late acceptance/input and retain uncertain acceptance after lost replies without unsafe replacement.
- [x] Admission atomically bounds pending tasks, including input/approval/capacity waits; full queues decline as busy and waiting tasks cannot execute or refresh their original deadline.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

- 2026-11-08: Completed at `faa4841` after seven meaningful red regressions and
  both independent review axes returning zero residual findings. Full local and
  real Linux component validation passed; user-authorized publication/merge follows.

## Answer

Implemented exact asynchronous request admission, durable receipts distinct from
acceptance, independent requester/receiving-owner approval, original-authority
checks and the approved default-denied inline-input exception. Separate deferred
input requires fresh disclosure, schema and current task authority. Pending input,
approval and capacity waits are bounded atomically. The coordinator captures and
fences its generation across remote checks while an independent heartbeat renews
leadership. A fair bounded scan prevents ungranted approval backlogs starving work.

The protected requester compatibility interface retains operation identity,
original deadlines, tried providers and cumulative request counts across restart.
Explicit never-accepted declines permit bounded search; unknown acceptance never
permits replacement. Complete draft validation precedes intent/accounting, metadata
has an independent byte limit, and every retained inline-input copy is charged
before approval consumption or task acceptance becomes durable.

Reviewed source `faa4841` passes full macOS quality: 147 tests, 167 explicit Linux
skips, formatting, Ruff, strict mypy, imports, contracts and frozen builds. All
167 distinct real Linux integration cases pass, with 179 Linux passes including
selected SDK checks, matching runtime wheels and a clean frozen dependency audit.
The only final test adjustment corrects a legacy absent-route expectation to the
new authenticated work route's 401; other tested inputs/runtime are byte-identical.
[PR description and exact commands](../13-pr.md), [review](../reviews/13-code-review.md),
[qualification](../evidence/13/qualification.json) and
[acceptance contributions](../evidence/13/acceptance-mapping.json) retain evidence.
No GitHub Actions were used. One earlier intermittent 401 did not recur in focused
or sequence diagnostics and the clean cohort; it remains an explicit
[unconfirmed follow-up](../follow-ups/local-qualification-401.md).

This is local PostgreSQL/Keycloak component compatibility. Workers, planning,
execution repetition, delegation, supervisor stopping/report transport, physical
artifacts and release/workload/rootless qualification remain with their owning
tickets. Existing root observations remain a protected compatibility seam; claims
with unknown acceptance retain conservative outstanding reservations.

- 2026-11-08: Published [PR #14](https://github.com/pedrodcp/mycelial-maf/pull/14) with exact local validation commands/results and the retained availability observation; user authorized green-validation squash integration.
