# 28: Select collaborators using local performance evidence

Type: task
Status: ready-for-agent
Blocked by: 27
Milestone: M5
Execution: Integrated via PR #29 at 0272c38; local component qualification complete.
Updated: 2026-11-11

**What to build:** A requester rotates among eligible collaborators by default and can optionally rank them using bounded local capability-specific evidence.

## Acceptance criteria

- [x] Record capability/contract-scoped local samples with separate provider completion, validation, decline, attribution, unknown and unverified outcomes.
- [x] Deduplicate transport retries without merging distinct attempts or attributing network/validator uncertainty as proven provider failure.
- [x] Rotate eligible candidates deterministically under the approved selection rules; missing history alone cannot exclude a participant.
- [x] An approved bounded ranker can reorder eligible candidates only; neither scores nor past success bypass current membership, policy, disclosure, retry safety or remaining limits.
- [x] Expose bounded authorised performance inspection and exercise decline/fallback/exhaustion without introducing a shared network-wide reputation service.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

## Answer

Implemented local capability/contract-scoped samples with independent provider,
schema/application check and attribution observations, safe structured reasons,
immutable request/task/validator-invocation lineage and fixed first-receipt retention.
Transport retries deduplicate; distinct requests and check attempts remain distinct.
Unknown execution or requester-side errors do not establish provider failure.

The existing requester now rotates by stable eligible agent IDs after the durable
per-capability cursor, including restart and membership changes. The cursor commits
with the immutable attempt; stale concurrent selection fails before admission.
Existing policy, membership, original-authority disclosure, retry and budget guards
remain in force. Optional installed activated rankers receive bounded local outcome
records/counts/censoring and can return only an exact candidate permutation.

Owner API/SDK/CLI expose private bounded pages, sample counts and censoring.
Migration `0023_performance` uses explicit least-privilege operator provisioning.
See [operator guide](../../../docs/toolchain/performance.md),
[qualification](../evidence/28/qualification.json),
[acceptance contributions](../evidence/28/acceptance-mapping.json),
[independent review](../reviews/28-code-review.md) and [PR record](../28-pr.md).
Native/Linux full quality each passed 231 tests with 370 explicit skips; 11 Linux
performance and two requester regression cases pass. All 144 installed source and
resource entries and wheel hashes match. No hosted Actions were used. This does
not establish production adapters or later topology/security/workload/release gates.

- 2026-11-11: [PR #29](https://github.com/pedrodcp/mycelial-maf/pull/29) squash-merged into develop at `0272c38d1f0cfdaaa2d03b66404a4e54006902b6`.
