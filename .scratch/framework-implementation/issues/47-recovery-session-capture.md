# 47: Complete the remaining session capture

Type: task
Status: done
Blocked by: 31
Milestone: M5
PR: [#40](https://github.com/pedrodcp/mycelial-maf/pull/40), [#51](https://github.com/pedrodcp/mycelial-maf/pull/51)
Updated: 2026-11-23

**What to build:** Complete the finite missing `session` producer/guard matrix
below, retaining all finished ticket31 slices. Do not enable restored work.

## Remaining transition list

1. Worker roles and job generations outside the finished first capability launch/session-replacement/finish/return/reconcile subsets.
2. Mandatory interruption/revocation and remaining stop/outcome paths, bound to the original stable job and exact channel generation.
3. Checkpoint continuation and retained-checkpoint lifecycle/cleanup, with original input/action-ledger bounds. Session expiry/revocation alone never proves worker stopping.

## Owning and dependent boundaries

**Owning source inventory:** `WorkerStore.prepare`, `replace_session`, `_revoke`, `finish`, `interrupted`, `return_pending`; worker generation/job identity and launch/stop observations; `ExecutionRecovery.checkpoint/reconcile_stopped/decision/continue_checkpoint` and continuation commit.

**Dependent uses:** `WorkerStore.context/guard/action/run_prepared`; installed supervisor launch/reconcile; checkpoint compatibility and action-ledger guards; capacity release only from authenticated stable-job evidence.

Inventory frozen at the 2026-11-17 redirect (pre-rebase validated source
`eb8d49e`; source inventory SHA-256 `d5747c9db55b82fb405df8065ccdd1e4f272140513ce7de95814a22630c991e5`). The existing implemented
subset is retained in ticket31 and is not work to redo. Epoch qualification and
latest-state/live joins are owned by [49](49-recovery-epoch-linkage-and-reconciliation.md).

## Finite exit criteria

- [x] Freeze an enumerated transition/owning-method matrix for the remaining list above, distinguishing finished ticket31 evidence from missing paths. Complete every entry in that matrix; later new behavior requires a separate issue rather than an open-ended exit condition.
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

- 2026-11-17: Split from ticket31 by explicit user direction. Breakdown shown in chat before file creation. No implementation started; do not weaken existing guards or advertise scope coverage to close this ticket.
- 2026-11-19: Ported from the superseded desktop continuation branch (closed PR #39) onto `codex/checkpoint-removal-and-restore-expiry` from develop `4655765`. Item 3 now has its first retained-state cleanup observation: after mandatory expiry, a commit-only `worker_checkpoint_state_removed` record (schema 58) is published under the generic deletion intent, bound to the exact committed creation, and joined by the custodian, restore reader and checkpoint projection, which shortens `delete_by` while keeping holds. It attests only logical SQL removal. Checkpoint continuation, other roles/generations and scope coverage remain open; `session` stays uncovered.
- 2026-11-22: Phase A froze the remaining matrix in [47-session-matrix.md](../47-session-matrix.md): W1–W6 and D1–D5 (continued-job generations and decision-job roles), I1–I6 (mandatory interruption/revocation and remaining stop guards), K1–K5 (continuation and retained-checkpoint lifecycle), with decisions 1–13 recorded per the user's direction. No product code changed.
- 2026-11-23: WP0–WP5 implement the matrix. `recovery_session_change_types.py` and `recovery_session_changes.py` add the closed typed capture (`store.session`), with one captured root per job (`job_root`). Migration `0080_session_changes` adds the relay, enrollment and gap tables, replaces the `worker_jobs` foreign keys with guard triggers, and keeps `worker_jobs`, `worker_history` and retained checkpoint metadata append-only. Control backup `control-v80`. The owners in `workers.py`, `recovery.py`, `decisions.py`, `cancellation.py` and `recovery_worker_checkpoint.py` use it, and the custodian and restore reader join the new records. Decisions 14–53 are in the matrix: 14–40 from the work packages, 50–51 from the installed runs (a runtime without a captured coordinator lease does not sweep; continuation cases run in the service container), and 52–53 from the [code review](../reviews/47-code-review.md) (exact retries survive moved capacity counters; W2 checkpoints bind their handler). Retention changes to saved checkpoints move to [ticket 61](61-checkpoint-retention-capture.md). The installed runs found only fixture defects. The [Standards/Spec review](../reviews/47-standards-spec-review.md) is PASS WITH FINDINGS, and S-1 to S-6 are resolved. Evidence is in [47-validation.md](../47-validation.md). `coverageScopes` stays empty and restored work stays quarantined.
- 2026-11-23: The installed decisions run found that D2 closes had no quota owner under accounting plus session capture. Decision 54 binds the session intent as the quota owner. Two installed interruption cases with accounting enrolled were added. On image `ef3060c3…` (src `2c74ba8`) all 23 session cases pass. Native checks on `5cf998c` are clean (877 passed). Exit criteria 2–6 are met with the open items listed in [47-validation.md](../47-validation.md) "Not done or uncertain". `session` stays uncovered.

## Answer

The finite transition matrix in [47-session-matrix.md](../47-session-matrix.md) is implemented and
merged; the PR line above links it. The [validation record](../47-validation.md),
[code review](../reviews/47-code-review.md) and
[Standards/Spec review](../reviews/47-standards-spec-review.md) hold the evidence. The open items are listed under "Not done or
uncertain" in the validation record, and `session` stays uncovered.
Restored work stays quarantined until tickets 49 and 50.
