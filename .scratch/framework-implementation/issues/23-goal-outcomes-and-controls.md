# 23: Apply goal outcomes and owner controls

Type: task
Status: ready-for-agent
Blocked by: 22
Milestone: M4
Execution: Claimed on `codex/23-goal-outcomes-and-controls`.
Updated: 2026-11-10

**What to build:** An owner observes and controls goal pursuit with accurate achievement, blockage, suspension, failure, cancellation and expiry outcomes independent of task stopping.

## Acceptance criteria

- [ ] Evaluate declared trusted satisfaction/terminal-failure criteria; missing evidence blocks and completed plan tasks alone do not establish achievement.
- [ ] Recover a temporary blocker automatically only when current checks pass; explicit suspension requires owner resumption and terminal goals never reopen from late evidence.
- [ ] Achievement/suspension stop fresh plan dispatch and withdraw unanswered requests while valid accepted tasks may finish; failure/cancellation/expiry additionally request cancellation of unfinished work.
- [ ] Track withdrawal requested/confirmed and acceptance races without claiming work never started; preserve separately the actual or unknown task/child outcomes and completed effects.
- [ ] Expose outstanding tasks and retained late results without changing terminal goal state, and retain authorised explicit task cancellation.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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
