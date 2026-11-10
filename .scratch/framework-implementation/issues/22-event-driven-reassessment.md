# 22: Reassess goals from durable events

Type: task
Status: ready-for-agent
Blocked by: 21
Milestone: M4
Execution: Claimed on `codex/22-event-driven-reassessment`.
Updated: 2026-11-10

**What to build:** Authorised events and periodic checks reassess a goal through its current coordinated plan without duplicating triggered work or silently spending allowances.

## Acceptance criteria

- [ ] Expose typed owner/peer event publication with exact source/type scopes and durable source-event deduplication; event authority cannot become goal/policy-management authority.
- [ ] Retain individual events and recover pending evaluation after restart while coalescing only scheduling wakeups for the same goal.
- [ ] Serialise evaluation/revision against the goal, charge only actual revision attempts and preserve accepted tasks/contracts and cumulative work limits.
- [ ] Do not issue work or charge revision allowance when a monitoring event changes no required work; repeated lost-ack delivery cannot create another event-triggered attempt.
- [ ] Use bounded scheduled reassessment for relevant blockers; events grant no permission and cannot resume explicit suspension or reopen terminal goals.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A21, A22, A26, A27, A46. This ticket contributes its stated slice of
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

- 2026-11-10: PR #22 is merged at `38a1e8f`. Claimed from current develop. User authorises recommended event-ingress and installed controller/planning seams, with `origin/develop` as review base. Preserve event evidence, accepted/uncertain work, and cumulative accounting; stop at PR creation.
