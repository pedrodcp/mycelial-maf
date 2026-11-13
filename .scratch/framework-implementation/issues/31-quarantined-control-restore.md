# 31: Restore into quarantine and reconcile authority

Type: task
Status: ready-for-agent
Blocked by: 30
Milestone: M5
Execution: In implementation on codex/31-restore-continuation from develop 21f93ad; original worktree preserved.
Updated: 2026-11-13

**What to build:** An operator restores verified control records into isolated read-only service and enables only work whose current authority, accounting and effects can be reconciled.

## Acceptance criteria

- [ ] Restore into isolated storage with egress/dispatch disabled; reject tampered, wrong-signer, expired or incompatible archives and verify the independent trusted signer registry.
- [ ] Apply independently retained current deletion/revocation/fencing records, expire restored authority and revoke old sessions/coordinator claims before considering fresh work.
- [ ] Missing latest usage/action/child ledgers or deletion history quarantines affected state; payload loss stays explicit and missing records never prove non-execution.
- [ ] Requery live identity/membership and reconcile supervisor, allocations, child tasks and external effects before enabling proven-safe operations; unknown effects retain reservations/tombstones.
- [ ] Run the specified disk-loss drill with known control/payload records, verify excluded payloads stay excluded and measure control RPO/read-only RTO against the one-hour gates without inventing a full-work recovery bound.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A55, A77, A82. This ticket contributes its stated slice of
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

- 2026-11-13: Resumed the interrupted original work in the writable managed checkout, adopting its 32 commits through `dce2c22` and preserving all pending files plus a separate verified backup. The callback observation and planner publication barrier remain in place. Added real-provider negative-decision reconciliation with separately rechecked `peer:budget:allocate` authority and live membership; provider callbacks retain `peer:budget:claim`. Genuine live-withdrawal red returned `accounting_observation_reconciliation_required` (106.12s); initial green passes (121.11s). Expanded owner-as-peer denial, absent-provider preservation, callback crash/outage and live-retry cases pass together (2 Linux cases, 242.03s). Both independent slice reviewers report no actionable runtime defects. Affected planner compatibility also passes (2 cases, 279.44s); the earlier uncertain-request failure is retained without attributing its cause. Broader source capture, completeness, accepted-task lifecycle reconciliation and whole-ticket review remain pending. Stop after ticket 31 is complete and its PR is created; do not merge or start 32.

- 2026-11-13: First owner-original file plans now precede staging SQL and any byte copy. Verified fsync/publication completion commits atomically with availability, and pending independent publication blocks reads while preserving file/quota/completion for retry. Genuine missing-plan red (8.93s) becomes green (14.77s); expanded public restore replay and live/expired custody-outage cases pass together (three cases, 79.21s). Native Ruff/format/strict mypy pass 346 files and frozen catalogue compatibility passes (1.39s). Independent Standards/Spec reviews report zero hard/actionable findings; the optional duplicated hash comparison is consolidated and re-reviewed. Remaining owning capture, completeness and live reconciliation remain pending. Stop after full ticket31 and PR creation; do not merge or start32.

- 2026-11-13: Added captured root issuance (installed green 83.97s; precommit crash characterization 91.23s), revision-scoped original retention floors (19.46s), and current denial application into a separate passive quarantine overlay. A genuine custody-outage cleanup red left expired content behind (`policy_sync_required`, 18.29s); accepting stricter committed DB periods fixes it. Normal floor, outage cleanup and denial-overlay cases pass together (115.71s). Native static checks pass 331 files; independent slice reviews report no hard standards/spec defects, with optional boundary consolidation and conservative allocation closure behavior tracked separately. All restored authority remains quarantined; broader owning capture, source completeness and live reconciliation are still pending. Stop after full ticket 31 and its PR; do not merge or start 32.

- 2026-11-13: First-original collection now reserves its typed retention plan in independent custody before payload SQL. The installed crash-before-commit/retry tracer passes (18.12s), preserving the first clocks, metadata digest and transaction identity. Schema/table-set 37 explicitly excludes source-local capture state; frozen older restore catalogues remain supported. Affected historical journal/read regressions pass five cases. Combining collection with existing cleanup exposed a duplicate-obligation regression; exact full-bound terminal reuse fixes it, and all four collection/expiry cases pass together (98.35s), including custody outage and SIGSTOP. Independent collection Standards/Spec reviews report zero actionable findings, with the small terminal-reuse addition separately reviewed. Broader source capture, completeness and reconciliation remain in progress; this is not whole-ticket readiness.

- 2026-11-13: Added the first inline-expiry custody slice at the agreed retention SDK seam. The behavior red observed zero obligation/completion records after actual cleanup (52.71s); the initial green passes (1 case, 77.11s). The expanded online/outage cases pass in the in-progress affected cohort: unavailable custody does not delay actual local removal, its failure is owner-visible, and source/custodian restart retries the same bounded records. Current source also pins actual database authority and rechecks profile identity before persisting publication progress; final candidate validation and independent review are pending. This does not establish direct-SQL/other-family deletion capture, completeness enrollment, current overlays, live recovery reconciliation or whole-ticket readiness. Source-local progress tables are explicitly excluded from versioned control backups.

- 2026-11-13: Independent Standards review found zero issues in `527c1e6`; Spec review found unstable pre-SQL revocation intent identity (P2). The real source-interruption red reproduced an unresolved reservation; stable producer/epoch/target-bound UUIDv5 identity and concurrent-winner reuse correct it. Combined restart/concurrent-duplicate Linux tracer passes (1 case, 20.22s). Corrected the unfinished restore-reader privilege fixture to grant schema access in the actual target database; it then demonstrated that `NOINHERIT` plus `SET ROLE pg_write_all_data` bypassed the reader guard. Rejecting explicit role memberships fixes it (1 Linux case, 59.49s). Original behavior reds and green outputs retained separately. Inline deletion capture red now reaches its intended assertion: local removal succeeds but independent obligation/completion records are absent. That slice remains next; no complete capture coverage or reconciliation claimed.

- 2026-11-13: Continued in the main managed checkout on `codex/31-restore-continuation`, preserving the interrupted original checkout and its 14 commits plus unfinished files. Ticket 28/29/30 integration verified against fetched `origin/develop` at `21f93ad`. Operator revocation custody tracer passes on the real local Linux TLS PostgreSQL/distinct-UID harness (1 case, 11.30s); native frozen catalogue compatibility passes (1 case, 1.56s), strict mypy passes 309 files. This remains partial ticket work: deletion capture, complete source coverage/current reconciliation, final review and full qualification remain pending. The deletion tracer's first run failed during fixture setup at 80% VM disk pressure; retained separately. Removed only unused Docker build cache older than 24 hours (1.864 GB), reducing VM use to 73%, before retrying.

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-12: User approved independently retained signed recovery journals with operator-registered authorities and monotonic completeness checkpoints. The implementation design is [31-design.md](../31-design.md). Backup signer registration alone does not authorize current journal/fencing evidence. Missing capture coverage, current checkpoints or unresolved transactions keep affected authority quarantined; intent must be independently durable before covered mutation/ack/effect. This is design preparation only: execution remains not started and blocked by ticket 30 integration.

- 2026-11-12: Claimed after ticket 30 integrated through PR #31 at `21f93ad`. The first vertical slice restores a real authenticated encrypted archive into isolated read-only quarantine, inspects safe control records, and denies content use/mutation/dispatch. Tests use the already approved owner SDK/CLI and installed durable compatibility harness. Signed-journal custody/completeness and later reconciliation follow without inferring missing usage or stopping evidence. Existing backup verification/content-use gates remain unchanged.

- 2026-11-12: First quarantine-only CLI slice passes its real installed Linux tracer (1 case, 62.660s): authenticated encrypted source, preserved uncertain claim/capacity revision, omitted private/configuration bodies, reader-only inspection without writer/decryption credentials, and actual DML/private-table denial. The initial unsupported CLI red (56.77s) and corrected capacity DTO expectation failure remain preserved. Shared authentication regressions pass 17 native cases (15.09s) with explicit age/opt-in flags. This is an intermediate slice: signed journal custody/capture, current reconciliation, fault/restart and disk-loss drill remain pending.

- 2026-11-13: Committed reader-only lost-reply status (8d24327), independent signed custody (254041f), and finite-spool terminal-reservation validation (8614140). Installed Linux tracers passed 1 case each in 50.59s, 13.72s and 12.40s. Source coordinator capture now has an actual missing-guard red (45.24s); its earlier timestamp fixture failure is preserved separately. Source capture/reconciliation, fault coverage and disk-loss drill remain in progress. [Operator recovery notes](../../../docs/recovery.md) describe the implemented quarantine boundaries.

- 2026-11-13: Adopted the authorized continuation commits through `59e1571` while preserving prior pending work. Latest authority/profile hardening passes its two installed Linux cases (170.52s); the earlier ten-case cohort (398.23s) is labeled pre-hardening. Fresh deletion-slice review found synchronous custody RPCs could delay required expiry. A real paused-custodian red reproduced the delay (69.26s); separate cleanup/publication tasks correct it, with three installed cases passing (82.80s) and fresh Standards/Spec re-reviews each reporting zero actionable findings. This is post-removal observation evidence only; first-collection/floor/file capture, broader source coverage, current overlays and live reconciliation remain pending. The user now requests stopping after ticket 31 is fully done and its PR is created.
