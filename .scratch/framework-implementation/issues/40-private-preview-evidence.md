# 40: Assemble private-preview release evidence

Type: task
Status: ready-for-agent
Blocked by: 39
Milestone: M6
Execution: Blocked on ticket 38/39 reference workload and soak evidence; no release claim.
Updated: 2026-11-06

**What to build:** A reviewer can decide whether the private v0.1 preview meets every approved release gate using a complete reproducible evidence package and operator instructions.

## Acceptance criteria

- [ ] Map all 107 requirements and 85 acceptance IDs to actual implemented tests and retained results across all nine planned test families, every route and both reference applications.
- [ ] Include the exact available secure dependency/image lock, dependency/license inventory, signed/digested build and reproducible platform/workload manifests.
- [ ] Require green correctness, identity/policy/disclosure, fault/concurrency, isolation, upgrade/restore, three measured runs and soak gates, with no unresolved exploitable critical/high finding.
- [ ] Document reviewed remaining risks, tested bounds, installation, migration/rollback, credential/admin recovery, diagnostics, retention and backup/restore procedures.
- [ ] Keep specification readiness, implementation completion and release qualification distinct; assembling evidence does not publish source/packages, deploy hosted service or authorise paid infrastructure.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A85. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M6: API/CLI examples and qualification](../../framework/issues/07-qualification-and-private-preview.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-06: Blocked on ticket 38/39 reference workload and soak evidence; no release claim. This records scope only; approved blocking edges and acceptance gates remain unchanged.
