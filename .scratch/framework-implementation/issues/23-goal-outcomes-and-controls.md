# 23: Apply goal outcomes and owner controls

Type: task
Status: ready-for-agent
Blocked by: 22
Milestone: M4
Execution: Implemented and verified on `codex/23-goal-outcomes-and-controls`; ready for feature PR into `develop`, without merging.
Updated: 2026-11-11

**What to build:** An owner observes and controls goal pursuit with accurate achievement, blockage, suspension, failure, cancellation and expiry outcomes independent of task stopping.

## Acceptance criteria

- [x] Evaluate declared trusted satisfaction/terminal-failure criteria; missing evidence blocks and completed plan tasks alone do not establish achievement.
- [x] Recover a temporary blocker automatically only when current checks pass; explicit suspension requires owner resumption and terminal goals never reopen from late evidence.
- [x] Achievement/suspension stop fresh plan dispatch and withdraw unanswered requests while valid accepted tasks may finish; failure/cancellation/expiry additionally request cancellation of unfinished work.
- [x] Track withdrawal requested/confirmed and acceptance races without claiming work never started; preserve separately the actual or unknown task/child outcomes and completed effects.
- [x] Expose outstanding tasks and retained late results without changing terminal goal state, and retain authorised explicit task cancellation.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A10, A26, A27, A28, A32, A33, A34, A35, A50, A51. This ticket contributes its stated slice of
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

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-10: PR #23 is merged at `9c68180`. Claimed from integrated ticket 22. Continue the user-authorised recommended owner API/SDK/CLI and installed trusted-check/control reconciliation seams, reviewing against `9c68180`; stop at feature PR creation without merging.

- 2026-11-10: Final runtime and deterministic fixture source `b5b0081`. Root
  outcome checks, durable work controls and API/SDK/CLI surfaces are implemented.
  Real integration exposed and fixed missing task-observation revision advancement
  and stale pre-dispatch `not_sent` state after a durable claim. Independent
  Standards and Spec reviews report zero residual findings on the corrected source.
- 2026-11-10: Full native validation passes 225 tests with 297 explicit opt-in
  skips. Final Linux outcome matrix passes 16 cases; both lost-acceptance owner
  suspension/cancellation cases pass. Remaining worker/regression/quality cohorts
  are running. No Actions, merge, ticket 24 claim or release qualification.

## Answer

Implemented on final runtime `711777b`, from integrated ticket 22 / PR #23
(`9c68180`). The [boundary profile](../../../docs/contracts/v1/goal-outcomes.md)
describes installed trusted checks and separate owner work controls.

- Pinned declared checks consume current authorised evidence; confirmed terminal
  failure prevails independently of satisfaction. Missing/error evidence stays
  unknown, completed tasks do not establish root achievement, and unchanged
  rejection retains its original check time. Final consumption rechecks owner,
  goal revision, evidence and database-clock deadline; terminal roots never reopen.
- Outcome blockers recover only with current permitted progress/checks. Explicit
  suspension requires owner resumption; standing satisfaction never implies a
  finite achieved lifecycle. Standing renewal remains ticket 24.
- Achievement/suspension close unanswered original requests while valid accepted
  tasks may finish. Failure/cancellation/expiry persist cancellation intent too.
  Durable claims supersede early `not_sent` observations before stop decisions.
  Goal lifecycle, withdrawal/acceptance, actual or unknown cessation, descendant
  stopping and external effects remain separate. Stable messages survive restart.
- Owner API/SDK/CLI inspect retained tasks and late result references, with
  separate authorised task cancellation after achievement. Actual result bytes
  remain behind the existing provider owner API; artifact transfer/production
  requester validation remain tickets 26–27.
- Original requests stay closed after resume. A separately authorised retry
  creates a distinct request/unit under current scope, plan, safety, policy,
  approval, deadline and budget checks, preserving older execution reservations.

Final evidence has **79 distinct real Linux component cases with passing latest
outcomes**: 26 outcome/work cases and 53 regressions. Both native and Linux full
quality pass **225 tests / 297 explicit opt-in skips**. Frozen lock, format/lint,
strict types, imports/contracts and builds pass. Native/Linux wheel hashes and
**125** installed source/resource entries match. Both independent review axes have
zero residual findings. No GitHub Actions were dispatched.

[PR evidence](../23-pr.md), [qualification](../evidence/23/qualification.json),
[raw-report aggregation](../evidence/23/test-results.json),
[acceptance mapping](../evidence/23/acceptance-mapping.json),
[independent review](../reviews/23-code-review.md), and
[original observations](../follow-ups/23-local-qualification-observations.md)
retain exact commands, source phases, corrected bugs, fixture failures and reruns.
Prior failures remain intact; aggregation supersedes only the same rerun case.

This is trusted-process component compatibility on the existing 4-CPU/6-GiB/
32-GiB Ubuntu ARM64 VM, with explicit fixture windows. Production domain evidence
integrations, standing renewal, transfer/requester-validation selection and full
supported topology/Linux isolation/reference workload/soak/release gates remain
pending. Stop at feature PR creation into `develop`; do not merge or claim ticket 24.
