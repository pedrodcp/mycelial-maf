# 50: Enable proven-safe fresh work after restore

Type: task
Status: in-progress
Blocked by: 31, 41, 42, 43, 44, 45, 46, 47, 48, 49
Milestone: M5
Updated: 2026-12-30

**What to build:** Add explicit positive re-enablement only for operations whose
complete dependency closure, current authority, accounting and effects are
proven safe after restore. Keep all other operations read-only or quarantined.

## Finite exit criteria

- [ ] Freeze an operation/dependency eligibility matrix for the supported public operations. For each, identify required qualified scopes/epochs, latest ledgers, current authority/owner permission, payload/configuration availability, supervisor, child and effect evidence from49.
- [ ] Implement explicit bounded operator enablement and runtime rechecks. No archive/session/coordinator claim, missing row, elapsed lease or timeout grants new authority. Require freshly provisioned credentials/current policy; preserve all original retention/deadline/limit ceilings.
- [ ] Keep unknown effects/stopping/children and missing payloads quarantined with reservations/tombstones. No automatic resend, replay, quota reset/refund, grant reuse or configuration-body rehydration from archive inclusion alone.
- [ ] Demonstrate positive eligible restored operations after actual source loss through public SDK/API/CLI and real current authenticated dependencies. Verify exact original identities and no repeated irreversible effect or spent charge.
- [ ] Demonstrate denial/re-quarantine for every dependency class when missing, stale, contradictory, revoked or withdrawn between check and use, plus concurrent enable/disable and restart. Unrelated proven-safe operations may proceed only under the explicit matrix.
- [ ] Record exact commands/configuration/results/durations/skips and Standards/Spec review; map evidence to the remaining A55/A77/A82 slices without declaring later topology/workload/release gates passed.

## Design basis

- [Conservative ticket31](31-quarantined-control-restore.md), [scope inventory](../31-source-coverage.md), [epoch/reconciliation ticket49](49-recovery-epoch-linkage-and-reconciliation.md).
- [Approved specification](../../framework/spec.md), [operations](../../framework/implementation-and-operations.md), [traceability](../../framework/traceability.json), [ADR0002](../../../docs/adr/0002-independent-recovery-evidence.md).

## Comments

- 2026-11-17: Explicitly deferred out of31 by the user. Breakdown shown before file creation. No implementation started;31 remains safe with restored fresh work denied.
- 2026-12-30: Design step in the [re-enablement matrix](../50-reenablement-matrix.md). No code enables restored work yet.
- 2026-12-30: Work package 1, the gate (schema 0105). No command opens it yet.
- 2026-12-30: Work package 2, the successor database (schema 0106). No command fills one yet.
- 2026-12-30: Work package 3, the link with new keys and a new epoch. No command runs it yet.
- 2026-12-30: Work package 4, the `mycelial restore` commands, the watcher and the check before I/O.
- 2026-12-30: Work package 5, first part. A rebuilt agent does new work for another agent, with real services. It repaired four faults.
- 2026-12-30: Work package 5, second part. A rebuilt agent starts a goal, gives work to another agent, does one outside action, and is rebuilt after a second loss. It repaired four faults. Next: the independent review.
