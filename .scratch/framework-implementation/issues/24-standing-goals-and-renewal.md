# 24: Operate standing goals with explicit renewal

Type: task
Status: ready-for-agent
Blocked by: 23
Milestone: M4
Execution: Implemented, independently reviewed and verified on `codex/24-standing-goals-and-renewal`; ready for feature PR into `develop`, without merging.
Updated: 2026-11-11

**What to build:** A standing goal continually reports satisfaction and reacts to authorised changes while any allowance renewal follows an explicitly activated owner policy.

## Acceptance criteria

- [x] Standing goals remain active when satisfied and generate individually bounded tasks only when evaluation establishes permitted work is needed.
- [x] Renewal is disabled by default; an explicit interval policy applies the specified ceiling top-up formula under root-authority serialisation while preserving cumulative usage/manual increases.
- [x] Concurrent or repeated renewal cannot double top-up; after downtime process only the latest due interval without accumulating missed renewals.
- [x] Suspended/terminal goals and tighter descendants receive no unauthorised expansion, and renewed allowance neither extends deadlines nor grants disclosure/execution authority.
- [x] Demonstrate separate concurrency release, manual increase, request spending and revision spending through owner-visible records.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

## Answer

Implemented at the existing owner definition API/SDK/CLI and installed root
controller compatibility seams. Standing satisfaction remains separate from
lifecycle: satisfied goals keep observing, and fresh trusted unsatisfied evidence
with a permitted path is required for planning, preparation, root allocation and
first provider claim. Current goal/check definitions and deadlines remain fenced;
owner inspection of retained plans remains available.

Owner-activated interval policies bind to one existing standing root. No renewal
is enabled by default. Activation skips pre-activation intervals; downtime handles
only the latest due interval. Under the shared root lock, request and revision
ceilings independently become `max(current ceiling, used + target remaining)`.
Usage stays cumulative. The immutable interval record, quota charge and goal
update commit atomically, and exact retries return the original record. Storage
failure rolls back the top-up. Manual standing increases can exceed initial
defaults and remain visible; finite-goal caps and tighter accepted descendants
remain intact. Renewal cannot resume suspended/terminal goals, extend deadlines,
revive units or grant disclosure/execution permission.

Operator migration `0019_standing_goals` adds bounded policy cursors and append-only
runtime renewal records with explicit minimum grants. See the
[standing runtime guide](../../../docs/contracts/v1/standing-goals.md).

Final evidence: **65 distinct real Linux component cases with passing latest
outcomes** (13 ticket cases + 52 affected regressions); native and Linux full
quality each **225 passed / 310 explicit skips**. Frozen lock, formatting/lint,
strict types, imports/contracts and builds pass. Native/Linux installed source and
resources match across **127 entries**, and wheel hashes match. Both independent
review axes have zero residual findings. No GitHub Actions were dispatched.

[PR evidence](../24-pr.md), [qualification](../evidence/24/qualification.json),
[raw aggregation](../evidence/24/test-results.json),
[acceptance mapping](../evidence/24/acceptance-mapping.json),
[review](../reviews/24-code-review.md) and
[observations](../follow-ups/24-local-qualification-observations.md) record exact
commands/configuration, earlier failures, fixture windows and corrected findings.
The existing 4-CPU/6-GiB/32-GiB Ubuntu ARM64 VM provides component compatibility
only. Production observation adapters, supported topology/Linux isolation,
reference workloads, soak and release gates remain pending. Stop at PR creation
into `develop`; do not merge. Tickets 25 and 26 still require this PR's integration.
