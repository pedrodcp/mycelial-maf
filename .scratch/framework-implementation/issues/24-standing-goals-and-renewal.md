# 24: Operate standing goals with explicit renewal

Type: task
Status: ready-for-agent
Blocked by: 23
Milestone: M4
Execution: Claimed on `codex/24-standing-goals-and-renewal`.
Updated: 2026-11-11

**What to build:** A standing goal continually reports satisfaction and reacts to authorised changes while any allowance renewal follows an explicitly activated owner policy.

## Acceptance criteria

- [ ] Standing goals remain active when satisfied and generate individually bounded tasks only when evaluation establishes permitted work is needed.
- [ ] Renewal is disabled by default; an explicit interval policy applies the specified ceiling top-up formula under root-authority serialisation while preserving cumulative usage/manual increases.
- [ ] Concurrent or repeated renewal cannot double top-up; after downtime process only the latest due interval without accumulating missed renewals.
- [ ] Suspended/terminal goals and tighter descendants receive no unauthorised expansion, and renewed allowance neither extends deadlines nor grants disclosure/execution authority.
- [ ] Demonstrate separate concurrency release, manual increase, request spending and revision spending through owner-visible records.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A10, A31, A47, A69. This ticket contributes its stated slice of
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

- 2026-11-11: Ticket 23 merged via PR #24. Claimed ticket 24 with user-authorised recommended boundaries: existing owner policy API/SDK/CLI plus installed PostgreSQL renewal/controller compatibility seams. Review base: `cdd2033`. Stop at PR creation.
