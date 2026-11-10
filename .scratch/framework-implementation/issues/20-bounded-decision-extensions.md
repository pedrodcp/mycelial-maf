# 20: Run approved decision extensions safely

Type: task
Status: ready-for-agent
Blocked by: 15
Milestone: M3
Execution: Implemented, independently reviewed and locally component-qualified on `codex/20-bounded-decision-extensions`. Stop at feature PR creation.
Updated: 2026-11-10

**What to build:** An owner can activate installed decision extensions whose bounded typed output informs policy or planning without acquiring work-action authority.

## Acceptance criteria

- [x] Support installed decision roles for custom policy checks, planner/adapter translation, validators and rankers through the same isolated job/session machinery.
- [x] Enforce each framework-fixed output schema in addition to any tighter application schema; permissive owner schemas cannot promote invalid results into trusted decisions.
- [x] Decision workers receive no protected action scope, arbitrary sockets, secret handles resolved to values or credentials; action frames and stale sessions are rejected.
- [x] Bound time, resources, output and attempts; custom-check errors/timeouts deny, while other roles retain their defined error/unverified outcomes.
- [x] Activation pins code/profile/definition identity and revocation blocks fresh use; untrusted text cannot modify tool authority, policy or installed code.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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


## Answer

Implemented the user-approved explicit decision profile at installed compatibility
boundaries. Eight roles share the existing isolated job/session machinery, with
framework-fixed output schemas plus any tighter application schema. Policy checks
preserve allow/deny/require-approval and bounded evidence; failures deny. Validator
errors remain unverified, other roles retain error outcomes. Typed output remains
a proposal and cannot mutate work authority, installed code, policy or goal status.

Owner activation pins the exact installed code/image/profile/definition. Current
activation and the required installed context guard are rechecked before launch,
during execution and when admitting a result. Decision sessions have input/result
scopes only; both runners and launcher reject action frames and stale identities.
The restricted profile supplies no network/credential/host/engine access. Trusted
same-user development remains functional compatibility, not host isolation.

The durable invocation ledger reserves at most two separate decision slots, spends
each invocation once and retains unknown stopping across restart. Independent
supervisors enforce five-second startup and one-/two-second execution bounds;
repeated startup cannot extend them. Restart reconciliation uses authenticated
launcher stopping/never-started evidence, closes old sessions and preserves spent
IDs. Adapter proposals must resolve installed operations and allowed paths/inputs;
rankers must permute the already eligible candidates without adding/dropping peers.

Runtime `a07e058` has zero remaining independent Standards/Spec findings. Both full
frozen macOS/Linux quality suites pass **207 tests / 248 explicit integration
skips** each. All **56 distinct selected real Linux component cases** pass: 12
decision activation/precedence/revocation/recovery, 38 rootless worker/decision,
three policy and three trusted-worker regressions. Native/Linux builds pass,
wheel hashes match, and all 117 source/resource hashes match installed wheels on
both hosts. The final Linux matrix includes the corrected delayed-launch assertion;
subsequent edits are evidence/tracker records only.

[Exact PR evidence and commands](../20-pr.md),
[qualification](../evidence/20/qualification.json),
[acceptance slices](../evidence/20/acceptance-mapping.json),
[independent review](../reviews/20-code-review.md),
[original observations](../follow-ups/20-local-qualification-observations.md) and
[decision profile](../../../docs/contracts/v1/decision-extensions.md) retain the
scope. Apply `0015_decisions`, refresh runtime grants, and deploy matching runtime,
launcher and worker images together; preserve invocation/session/stopping records
and uncertain occupancy on rollback.

Existing broker/admission custom-check gates remain fail-closed until a consumer
integrates these decisions with transaction-local dispatch authority. The installed
context guard supplies current context/membership/input permission and higher-level
attempt accounting; generic peer launch, planning, requester validator trust and
performance integration remain their owning tickets. These are component slices
of A18/A52/A53/A62/A64/A65/A74/A75, not whole gates or M3 completion. Full topology,
hostile-input/security, workloads, soak and release qualification remain pending.
No hosted Actions, dependency/lock changes or new dependency audit. Interactive
owner CLI transport was not separately qualified. Stop after PR creation; do not
merge or claim ticket 21.
