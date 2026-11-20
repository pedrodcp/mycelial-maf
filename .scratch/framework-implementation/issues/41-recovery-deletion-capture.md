# 41: Complete the remaining deletion capture

Type: task
Status: ready-for-agent
Blocked by: 31
Milestone: M5
Execution: D1–D16 implemented, component-verified, and independently reviewed on PR #43. Pending integration; qualification remains separate.
Updated: 2026-11-20

**What to build:** Complete the finite missing `deletion` producer/guard matrix
below, retaining all finished ticket31 slices. Do not enable restored work.

## Remaining transition list

1. File retention floors, failed/abandoned staging and removal families beyond unchanged first-available files.
2. Task, received and transitive provenance; remaining configuration, history, event and payload first-retention bounds.
3. Consent changes, corresponding restrictive floors/access denials, and physical-removal obligations/completions at the owning SQL/cleanup boundaries.

## Owning and dependent boundaries

**Owning source inventory:** `OriginStore.register_original`, `register_derived`, `register_task_derivation`, `set_consent`; `ArtifactStore.put`, staging/availability and cleanup; `operator.reconfigure_retention`; retention SQL functions/triggers and `RetentionStore._poll_local`; configuration/history/event/body collection and cleanup in their owning stores.

**Dependent uses:** `OriginStore.describe/load/read`; `RetentionLedger.bound`; artifact manifest/open/disclosure and per-chunk guards; registered-content resolution for work/broker/planner/checkpoints; configuration claim/read/export and recipient copy checks.

Inventory frozen at the 2026-11-17 redirect (pre-rebase validated source
`eb8d49e`; source inventory SHA-256 `d5747c9db55b82fb405df8065ccdd1e4f272140513ce7de95814a22630c991e5`). The existing implemented
subset is retained in ticket31 and is not work to redo. Epoch qualification and
latest-state/live joins are owned by [49](49-recovery-epoch-linkage-and-reconciliation.md).

## Finite exit criteria

- [x] Complete the user-approved frozen matrix D1–D16. The enumerated transition and owning-method set is frozen; later behavior requires a separate issue.
- [x] Implement closed typed, bounded capture at those owners: independently durable intent before mutation, atomic owning SQL/immutable relay, and terminal publication before acknowledgement or dependent fresh use. Mandatory denial/expiry still occurs during custody outage with pending proof explicit.
- [x] Verify each entry through its public API/SDK/CLI or documented installed compatibility seam: normal behavior, unavailable custody, interrupted SQL/publication, exact retry/restart, concurrent conflicting use and source-loss evidence. Preserve original identities/clocks/limits and unknown outcomes.
- [x] Verify private payload/configuration bodies, credentials and arbitrary explanations never enter control journals; enforce authentication, authorization, least privilege and storage/time/frame limits.
- [x] Run formatting, lint, static type, contract and affected behavioral checks locally; record exact commands/configuration/results, failures, durations and skipped checks. Obtain Standards/Spec review and update the source inventory with links to evidence.
- [x] Leave restored work quarantined. This producer transition matrix grants no signed epoch/scope completeness by itself; ticket49 qualifies linkage and ticket50 owns positive re-enablement.

## Verification scope

Contributes only its named capture slice of A55, A77 and A82. Passing this ticket
must not declare those acceptance IDs or later topology/workload/release gates
passed. Existing source specification requirements remain authoritative.

## Design basis

- [Conservative ticket31](31-quarantined-control-restore.md).
- [Frozen source inventory](../31-source-coverage.md).
- [Recovery design and historical implementation notes](../31-design.md).
- [Approved specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Traceability](../../framework/traceability.json).
- [Independent recovery evidence ADR](../../../docs/adr/0002-independent-recovery-evidence.md).

## Comments

- 2026-11-20: D1–D4, D6, D14/D15, and local D8 pass their installed checks and independent reviews. Received D7/D8 passes six capture/fault cases across corrected cohorts and two worker compatibility checks. Final D7 validation-order review remains pending. D5 passes four installed cases and awaits review. D9–D13 and D16 remain pending.

- 2026-11-20: Claimed for the user's requested regression diagnosis and remaining implementation. The user requests incremental commits. See [execution record](../41-execution.md).
- 2026-11-20: The [diagnosis](../evidence/41/disclosure-diagnosis.md) reproduces deadline exhaustion on both revisions. The correction uses one exact current claim. The original installed integration case passes. Extreme source pressure still causes safe refusal.
- 2026-11-20: D14/D15 capture owner consent revisions. Grants require independent publication. Custody failure preserves local denial and an irreversible gap. [Evidence](../evidence/41/consent.md) records nine passing installed Linux cases and native validation. Review is pending.
- 2026-11-19: Claimed after ticket 33 merged (PR #42, `829cf69`). User approved the [frozen matrix](../41-deletion-matrix.md) D1–D16, an immediate fail-closed guard on task derivation under capture, and one closed capsule per phase for SQL history/payload kinds.
- 2026-11-19: Slice 1 committed on `codex/41-recovery-deletion-capture`; [draft PR #43](https://github.com/pedrodcp/mycelial-maf/pull/43) into `develop`. Starting D6 capture.
- 2026-11-19: D6 capture implemented and reviewed (fail-open after profile removal fixed). Open: the unprofiled work-retention case fails in its disclosure setup (`temporarily_unavailable`); undiagnosed. Not merge-ready.

- 2026-11-17: Split from ticket31 by explicit user direction. Breakdown shown in chat before file creation. No implementation started; do not weaken existing guards or advertise scope coverage to close this ticket.

- 2026-11-20: D1–D12 and D14/D15 complete their component validation and independent reviews. [D12 evidence](../evidence/41/history-bound.md) records first-bound history and restrictive membership gaps. D13 and D16 remain unfinished.

- 2026-11-20: D13 payload owners pass eleven installed cases across corrected cohorts. Both independent reviews confirm `85a77d9`. [Evidence](../evidence/41/payload-bound.md). D16 remains active.

## Answer

The finite approved D1–D16 matrix is complete.
The disclosure setup failure comes from two serial RPCs sharing one five-second deadline.
The correction performs one exact current claim and passes the original installed regression.
First bounds, denial, staging, provenance, configuration/history/payload capture, and all 20 SQL removal kinds are implemented.
Every implementation step has a separate commit.
Both independent review axes report zero remaining findings.
[Final evidence](../evidence/41/record-removal.md) records local commands, results, configuration, failures, and skipped checks.
No complete recovery scope or acceptance gate is claimed. Restored work stays quarantined.
