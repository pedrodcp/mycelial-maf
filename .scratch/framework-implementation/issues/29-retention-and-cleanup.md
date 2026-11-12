# 29: Enforce retention and report cleanup accurately

Type: task
Status: ready-for-agent
Blocked by: 25, 26
Milestone: M5
Execution: Integrated via PR #30 at 0c99e3c; local component evidence complete.
Updated: 2026-11-12

**What to build:** Content becomes unusable at its permitted expiry, cleanup preserves only authorised safety/history records, and owners receive accurate deletion outcomes.

## Acceptance criteria

- [x] Apply separate input/result, knowledge and audit/history lifetimes with earliest inherited original-owner expiry across shared/derived data; receiver policy can only shorten retention.
- [x] Deny fresh access/use at expiry even for running work and invalidate dependent missing evidence; cleanup completes within the specified reachable-local bound or reports an owner-visible failure.
- [x] Still-retained results of expired tasks remain correctly labelled and readable only when authorised; deleted content cannot fabricate non-acceptance or reopen pursuit.
- [x] Remove raw values, private error/evidence content and partial artifacts under their applicable lifetimes while retaining minimal permitted no-replay/accounting/deletion markers.
- [x] Report local, backup and remote cleanup states separately without claiming verified external/physical erasure; record cleanup failure and unavailable deletion evidence explicitly.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

- 2026-11-11: User authorises implementation subagents and selects registered content references with rejection/quarantine of unbound legacy values. Ticket 28 integrated via PR #29 at `0272c38`.
- 2026-11-11: Automatic approval review rejected both broad runtime DELETE grants and fixed expiry-only cleanup function authoring before execution. No destructive batch applied. Non-destructive ledger, read guards, provenance bindings, quarantine and owner dry-run/status remain implemented; physical cleanup is absent. Exact scope is in [cleanup approval](../follow-ups/29-cleanup-approval.md). Validation/review of this partial checkpoint is in progress. Do not treat ticket 29 or dependent tickets as complete.

- 2026-11-11: User explicitly approves implementing and testing the exact expiry-only cleanup scope in the linked approval record (reply: “yes”). Resume within that scope; no broad DELETE grants or unrelated erasure.
- 2026-11-12: Approved fixed control reason codes and legacy quarantine preserve task state, identities, stopping evidence and usage. The expiry-only implementation is committed at `d3b2622`; final installed validation and the remaining disclosure guard regression are in progress. Historical partial evidence above remains historical; cleanup approval is no longer a blocker.

- 2026-11-12: Approved cleanup implementation, final source-bound validation and independent review complete. Ready to integrate PR #30; subsequent ticket 30 has an approved explicit configuration-retention design.

## Answer

Implemented approved expiry-only cleanup, immutable first-collection ceilings and
current access guards. Registered input/result/knowledge/history and every known
ancestor can only shorten a bound. Operator decreases remain pinned after later
increases. Unknown legacy provenance stays quarantined with no invented clock.
Finite signals and registered content references replace unbound arbitrary data;
control reasons use fixed codes with private explanations separated.

Fixed migrator-owned SQL functions remove at most 64 proven-expired objects per
call. Anchored private-volume cleanup requires unlink and directory sync before
reservation release. Immutable removal evidence supports owner API/SDK/CLI
reports; missing payload alone never proves deletion. IDs, consumed budgets,
claims, uncertain stopping and no-replay state survive. Local logical removal,
backup uncertainty and remote-copy uncertainty remain separate.

Final runtime: `1828343`; final fixture snapshot: `de5a14a`. Native and Linux full
quality each pass **231 tests with 424 explicit skips**. There are **87 unique
successful installed component cases across source-bound cohorts**, including
45 on the final runtime and 42 unchanged cases inherited from `be5113d`. The
final production delta only qualifies two SQL deadline reads; both changed
branches pass on the final source. All 155 source/resource entries and both
wheel hashes match. See [qualification](../evidence/29/approved/qualification.json),
[exact commands](../evidence/29/approved/commands.md),
[acceptance mapping](../evidence/29/approved/acceptance-mapping.md), and
[independent review](../reviews/29-code-review.md).

Preserved failures include a reproducible PostgreSQL JIT compilation OOM, a
correct disk-pressure refusal, a component request window shorter than measured
setup, and SQL output-variable ambiguity exposed by actual removal checks. The
corrections retain resource/deadline guards and prior failed summaries. Earlier
policy setup503s remain unexplained; no precise cause is invented. The real
0024→0025 data migration preserves stopping/counters, quarantines raw legacy
reasons and is idempotent. Both review axes report no remaining findings.

This completes the ticket's local component slice. It does not establish physical
media/remote erasure, backup/restore, reference-host performance, supported
topology, complete Linux isolation, workload/soak or release qualification.
Those gates remain in their owning tickets. No Actions were dispatched.

The earlier non-destructive checkpoint (`cda6f66` / `be2ecaa`, 75 component cases)
is preserved in the parent evidence directory as historical qualification; its
former cleanup-approval blocker ended with explicit user approval. Current review:
[PR #30](https://github.com/pedrodcp/mycelial-maf/pull/30), targeting `develop`.

- 2026-11-12: PR #30 squash-merged into develop at `0c99e3c1be25f56b00dcecca0bef8ca53ca44637`; feature branch removed after integration. Ticket 30 resumed on a new branch from that develop.
