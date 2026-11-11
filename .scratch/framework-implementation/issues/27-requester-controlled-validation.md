# 27: Validate results with pinned requester checks

Type: task
Status: ready-for-agent
Blocked by: 25, 26
Milestone: M5
Execution: Claimed; implementation in progress.
Updated: 2026-11-11

**What to build:** A requester sees provider completion and its own pinned validation outcome separately, and dependent work advances only on the required trusted evidence.

## Acceptance criteria

- [ ] Pin requester-approved validator/criteria, contract, result and evidence identities; execute checks through bounded decision workers with the approved attempt/resource profile.
- [ ] Record schema conformance, validator pass, genuine rejection, execution error and absent suitable validator as distinct outcomes; errors leave evidence unverified.
- [ ] Reject expired/missing or changed evidence and prevent a changed check from silently reinterpreting an already pinned dependency.
- [ ] Failed/unverified required validation blocks dependent steps; permitted retry/fallback obeys current safety, policy, limits and deadlines without repeatedly rerunning rejection until success.
- [ ] Retain provider execution status and each check outcome separately; late validation cannot reopen a terminal goal or imply universal correctness.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A14, A37, A38, A74. This ticket contributes its stated slice of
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

- 2026-11-11: Claimed from develop `7f9f731` after PR #27 merged ticket 26. User authorises recommended boundaries: installed bounded validator execution, durable requester validation/dependency compatibility seam, and owner API/SDK/CLI inspection. No peer-supplied trusted evidence or production adapter activation. Review base: `7f9f731`.
