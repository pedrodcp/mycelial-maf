# 28: Select collaborators using local performance evidence

Type: task
Status: ready-for-agent
Blocked by: 27
Milestone: M5
Execution: Claimed; implementation in progress.
Updated: 2026-11-11

**What to build:** A requester rotates among eligible collaborators by default and can optionally rank them using bounded local capability-specific evidence.

## Acceptance criteria

- [ ] Record capability/contract-scoped local samples with separate provider completion, validation, decline, attribution, unknown and unverified outcomes.
- [ ] Deduplicate transport retries without merging distinct attempts or attributing network/validator uncertainty as proven provider failure.
- [ ] Rotate eligible candidates deterministically under the approved selection rules; missing history alone cannot exclude a participant.
- [ ] An approved bounded ranker can reorder eligible candidates only; neither scores nor past success bypass current membership, policy, disclosure, retry safety or remaining limits.
- [ ] Expose bounded authorised performance inspection and exercise decline/fallback/exhaustion without introducing a shared network-wide reputation service.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A03, A15, A49, A75. This ticket contributes its stated slice of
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

- 2026-11-11: Claimed after PR #28 merged ticket 27 at `cd114da`. User authorises remaining tickets and confirms durable installed compatibility, owner API/SDK/CLI and local Linux validation seams. Review base: `cd114da`.
