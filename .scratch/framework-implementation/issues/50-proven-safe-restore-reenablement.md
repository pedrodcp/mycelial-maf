# 50: Enable proven-safe fresh work after restore

Type: task
Status: done
PR: [#145](https://github.com/pedrodcp/mycelial-maf/pull/145)
Blocked by: 31, 41, 42, 43, 44, 45, 46, 47, 48, 49
Milestone: M5
Updated: 2026-12-30

**What to build:** Add explicit positive re-enablement only for operations whose
complete dependency closure, current authority, accounting and effects are
proven safe after restore. Keep all other operations read-only or quarantined.

## Finite exit criteria

- [x] Freeze an operation/dependency eligibility matrix for the supported public operations. For each, identify required qualified scopes/epochs, latest ledgers, current authority/owner permission, payload/configuration availability, supervisor, child and effect evidence from49.
- [x] Implement explicit bounded operator enablement and runtime rechecks. No archive/session/coordinator claim, missing row, elapsed lease or timeout grants new authority. Require freshly provisioned credentials/current policy; preserve all original retention/deadline/limit ceilings.
- [x] Keep unknown effects/stopping/children and missing payloads quarantined with reservations/tombstones. No automatic resend, replay, quota reset/refund, grant reuse or configuration-body rehydration from archive inclusion alone.
- [x] Demonstrate positive eligible restored operations after actual source loss through public SDK/API/CLI and real current authenticated dependencies. Verify exact original identities and no repeated irreversible effect or spent charge.
- [x] Demonstrate denial/re-quarantine for every dependency class when missing, stale, contradictory, revoked or withdrawn between check and use, plus concurrent enable/disable and restart. Unrelated proven-safe operations may proceed only under the explicit matrix.
- [x] Record exact commands/configuration/results/durations/skips and Standards/Spec review; map evidence to the remaining A55/A77/A82 slices without declaring later topology/workload/release gates passed.

## Design basis

- [Conservative ticket31](31-quarantined-control-restore.md), [scope inventory](../31-source-coverage.md), [epoch/reconciliation ticket49](49-recovery-epoch-linkage-and-reconciliation.md).
- [Approved specification](../../framework/spec.md), [operations](../../framework/implementation-and-operations.md), [traceability](../../framework/traceability.json), [ADR0002](../../../docs/adr/0002-independent-recovery-evidence.md).

## Answer

After the loss of its database, an agent can be built again in a new, clean database and do new
work. `mycelial restore prepare` copies only finished work and all usage, and refuses each other old
identity for ever. `link` and `activate` give new keys and a new epoch. All work is closed at the
start. The operator opens one class of work at a time with `enable`, after live checks and for a
limited time. The agent closes a class itself when its evidence ends. Old unfinished work does not
start again; it stays readable in quarantine. The network service stays denied.

The steps are in `docs/recovery.md`, the rules in the [matrix](../50-reenablement-matrix.md), the
proof and its limits in the [validation record](../50-validation.md), and the findings in the
[review](../reviews/50-standards-spec-review.md).

## Comments

- 2026-11-17: Explicitly deferred out of31 by the user. Breakdown shown before file creation. No implementation started;31 remains safe with restored fresh work denied.
- 2026-12-30: Design step in the [re-enablement matrix](../50-reenablement-matrix.md). No code enables restored work yet.
- 2026-12-30: Work package 1, the gate (schema 0105). No command opens it yet.
- 2026-12-30: Work package 2, the successor database (schema 0106). No command fills one yet.
- 2026-12-30: Work package 3, the link with new keys and a new epoch. No command runs it yet.
- 2026-12-30: Work package 4, the `mycelial restore` commands, the watcher and the check before I/O.
- 2026-12-30: Work package 5, first part. A rebuilt agent does new work for another agent, with real services. It repaired four faults.
- 2026-12-30: Work package 5, second part. A rebuilt agent starts a goal, gives work to another agent, does one outside action, and is rebuilt after a second loss. It repaired four faults. Next: the independent review.
- 2026-12-30: Independent review: no P1, four P2 and five P3 findings, all corrected or decided. Done. The owner has not yet answered Q1 of the matrix. The code has the safe answer (only new work). To continue old goals too would be a new ticket.
- 2026-12-30: The owner answered Q1 of the matrix: only new work after a restore. The code already does this.
