# 29: Enforce retention and report cleanup accurately

Type: task
Status: ready-for-agent
Blocked by: 25, 26
Milestone: M5
Execution: Claimed; retention-boundary implementation in progress.
Updated: 2026-11-11

**What to build:** Content becomes unusable at its permitted expiry, cleanup preserves only authorised safety/history records, and owners receive accurate deletion outcomes.

## Acceptance criteria

- [ ] Apply separate input/result, knowledge and audit/history lifetimes with earliest inherited original-owner expiry across shared/derived data; receiver policy can only shorten retention.
- [ ] Deny fresh access/use at expiry even for running work and invalidate dependent missing evidence; cleanup completes within the specified reachable-local bound or reports an owner-visible failure.
- [ ] Still-retained results of expired tasks remain correctly labelled and readable only when authorised; deleted content cannot fabricate non-acceptance or reopen pursuit.
- [ ] Remove raw values, private error/evidence content and partial artifacts under their applicable lifetimes while retaining minimal permitted no-replay/accounting/deletion markers.
- [ ] Report local, backup and remote cleanup states separately without claiming verified external/physical erasure; record cleanup failure and unavailable deletion evidence explicitly.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A19, A71, A76, A77. This ticket contributes its stated slice of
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

- 2026-11-11: User confirms durable compatibility, owner API/SDK/CLI and local Linux test seams for remaining tickets. Custom events are limited to non-sensitive signals and authorised content references; no content-bearing arbitrary JSON without retained provenance. Claimed from develop `cd114da` in an isolated checkout while ticket 28 validation finishes.
