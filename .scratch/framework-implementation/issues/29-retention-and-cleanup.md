# 29: Enforce retention and report cleanup accurately

Type: task
Status: ready-for-agent
Blocked by: 25, 26
Milestone: M5
Execution: Implementing approved expiry-only cleanup; draft PR #30 remains unmerged.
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

- 2026-11-11: User authorises implementation subagents and selects registered content references with rejection/quarantine of unbound legacy values. Ticket 28 integrated via PR #29 at `0272c38`.
- 2026-11-11: Automatic approval review rejected both broad runtime DELETE grants and fixed expiry-only cleanup function authoring before execution. No destructive batch applied. Non-destructive ledger, read guards, provenance bindings, quarantine and owner dry-run/status remain implemented; physical cleanup is absent. Exact scope is in [cleanup approval](../follow-ups/29-cleanup-approval.md). Validation/review of this partial checkpoint is in progress. Do not treat ticket 29 or dependent tickets as complete.

## Answer: partial checkpoint, blocked

Registered inline/file values now use separate first-collection input/result/
knowledge limits. Minimal immutable lineage keeps current local source expiry
usable independently of payload presence. Task/worker/checkpoint and performance
read guards apply their separate clocks without reopening terminal work. Broker
parameters, results, planner inputs/dependencies and nonempty goal evidence require
actual registered identities/bytes and source bounds; unbound legacy values are
quarantined. Owner API/SDK/CLI expose bounded metadata-only preview/status and
reports with `requiresApproval=true`, `cleaned=0`. The default maintenance loop is
observation only. No physical-cleanup routine, new broad deletion grant, file
unlink or quota reclamation was added by this slice.

Final runtime source is `cda6f66`; final fixture-only profile is `be2ecaa`.
Native and Linux full quality each pass **231 tests with 396 explicit skips**.
There are **75 unique successful installed Linux component cases**, selected
without rewriting the original failed run summaries. Source/resource manifests
match in all 152 entries and both wheel hashes match. Commands, exact selectors,
configuration, preserved failures and remaining gates are in
[qualification](../evidence/29/qualification.json),
[commands](../evidence/29/commands.md),
[acceptance mapping](../evidence/29/acceptance-mapping.md), and
[independent review](../reviews/29-code-review.md).

Review and runtime findings were corrected: safe broker finalization after expiry,
current knowledge lifetime, bounded maintenance progress, validated work delivery,
and condition fingerprints across retention I/O. The composite planning/work
fixture uses an explicit 512 MiB shared PostgreSQL cap after a confirmed 256 MiB
cgroup OOM; agent/worker limits and the VM are unchanged. One nonrecurring native
decision error remains recorded without an asserted cause; isolated and complete
reruns passed. No Actions were dispatched.

This remains a non-destructive partial checkpoint. Every ticket criterion stays
incomplete until the missing cleanup operations and their fault/quota/filesystem
proofs pass. Ticket 29 and dependent tickets 30–40 are blocked on explicit
[expiry-only cleanup authorization](../follow-ups/29-cleanup-approval.md).

Draft review checkpoint: [PR #30](https://github.com/pedrodcp/mycelial-maf/pull/30)
targets `develop` and remains unmerged while cleanup authorization is blocked.

- 2026-11-11: User explicitly approves implementing and testing the exact expiry-only cleanup scope in the linked approval record (reply: “yes”). Resume within that scope; no broad DELETE grants or unrelated erasure.
