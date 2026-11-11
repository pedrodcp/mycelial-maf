# 27: Validate results with pinned requester checks

Type: task
Status: ready-for-agent
Blocked by: 25, 26
Milestone: M5
Execution: Implemented and independently reviewed; local component verification complete; PR integration pending.
Updated: 2026-11-11

**What to build:** A requester sees provider completion and its own pinned validation outcome separately, and dependent work advances only on the required trusted evidence.

## Acceptance criteria

- [x] Pin requester-approved validator/criteria, contract, result and evidence identities; execute checks through bounded decision workers with the approved attempt/resource profile.
- [x] Record schema conformance, validator pass, genuine rejection, execution error and absent suitable validator as distinct outcomes; errors leave evidence unverified.
- [x] Reject expired/missing or changed evidence and prevent a changed check from silently reinterpreting an already pinned dependency.
- [x] Failed/unverified required validation blocks dependent steps; permitted retry/fallback obeys current safety, policy, limits and deadlines without repeatedly rerunning rejection until success.
- [x] Retain provider execution status and each check outcome separately; late validation cannot reopen a terminal goal or imply universal correctness.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

## Answer

Implemented within the authorised installed compatibility boundaries. The
requester pins its approved validator/criteria, exact task/contract/result/evidence
identities, schema and deadlines before wiring dependent work. The private durable
journal separates provider completion, schema state and each application
pass/rejection/unverified error. It spends attempts before launch and allows only
one explicit additional local attempt after an eligible error with confirmed
stopping. A rejection cannot be repeatedly rerun for that binding.

`ValidationStore.step_evidence` requires the dependency's original binding digest
and rechecks current context, handler activation, evidence identity/availability
and expiry inside its dispatch transaction. Changing a check cannot silently
replace that digest. The store does not dispatch replacement work, reset task
limits or change a goal lifecycle. Existing WorkRequester/PlanningStore authority,
retry safety, deadline and budget enforcement remains required.

Owner API/SDK/CLI list/show surfaces expose safe independent outcomes and bounded
reason codes, excluding raw values/criteria and exception text. Migration
`0022_validation` keeps private journals outside default control-only backups.
Evidence/error access expires with the earliest source retention boundary;
physical cleanup remains ticket 29.

Final exact results are recorded in [qualification](../evidence/27/qualification.json),
[acceptance contribution mapping](../evidence/27/acceptance-mapping.json),
[observations](../evidence/27/observations.md),
[independent review](../reviews/27-code-review.md) and
[PR evidence](../27-pr.md). See the
[operator/adapter guide](../../../docs/toolchain/validation.md) for runtime wiring
and deferred production integrations. This is component evidence for A14/A37/A38/A74,
not completion of their integrated gates. The requested stop is creation of the
feature PR against `develop`, without merging.

- 2026-11-11: Final local verification: native/Linux full quality each 231 passed, 359 explicit skips; 30 Linux components passed (18 validation + 12 decision regressions). All 140 installed source/resource entries and wheel hashes match. Standards/Spec review: zero findings. Feature PR creation into develop is the requested stop; no merge or hosted Actions.
