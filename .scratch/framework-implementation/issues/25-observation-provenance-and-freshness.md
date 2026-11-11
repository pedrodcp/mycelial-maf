# 25: Use observations with provenance and freshness

Type: task
Status: ready-for-agent
Blocked by: 24
Milestone: M5
Execution: Claimed on `codex/25-observation-provenance`; implementation in progress.
Updated: 2026-11-11

**What to build:** An owner can inspect persistent agent-scoped observations and use only evidence sufficiently fresh and unambiguous for the decision being made.

## Acceptance criteria

- [ ] Store immutable typed provenance/source/context/time metadata separately from retained values behind the replaceable knowledge-store interface and owner access checks.
- [ ] Apply the approved fact-type source-time freshness rules independently of retention; repeated receipt cannot make old evidence current.
- [ ] Preserve conflicting observations and expose explicit precedence/resolution views only through approved source ordering or new trusted evidence.
- [ ] Unresolved ambiguity or missing fresh evidence blocks dependent planning/policy decisions rather than selecting a convenient fact; recorded observations never replace authoritative external state.
- [ ] Knowledge list/show interfaces use bounded pagination and cannot expose another agent data or credentials; expired/missing values remain explicit.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A15, A71. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M5: Knowledge and artifacts](../../framework/issues/06-knowledge-and-artifacts.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-11: GitHub confirms ticket 24 integrated via PR #25 at `e3f04c1`. Claimed ticket 25 at the user-authorised recommended seams: owner observation API/SDK/CLI and installed typed ingestion/decision adapters. Existing original-content authority and retention remain mandatory. Review base: `e3f04c1`; stop at PR creation.
