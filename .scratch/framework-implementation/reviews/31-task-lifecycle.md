# Ticket 31: captured root task lifecycle reconciliation

Baseline: `803c8e1`; reviewed 2026-11-16. This slice retains root-side
continuation/settlement observations after the exact accepted observation is
independently captured. It does not complete ticket31 or owning provider capture.

The real stopped/effect-free cancellation reaches the missing behavior red
(132.17s). Typed `allocation_task_planned`/`allocation_task_reconciled` records
now bind the exact committed parent, task identity, source CAS and original spent
unit. Independent intent precedes SQL; source CAS and immutable relay are atomic;
authenticated terminal publication precedes acknowledgement and capacity reuse.
Continuation may close before settlement; uncertain child stopping or external
effects keep the reservation held. Request usage is never refunded.

Task revision/core consistency is shared by live capture, custody and replay.
The core digest excludes only independently calculated child/effect observations,
which can advance without a provider task revision. Equal-revision changes to
retained lifecycle/cancellation/execution facts and lower revisions are rejected.
Schema49 explicitly excludes source-local relays from archives and freezes its
catalogue pairing; bounded history verification authenticates all retained pairs.

## Standards

Initial review found missing runtime grants/readiness checks; an installed
allocation call failed under the actual provisioned role (93.92s). Correction
grants only `SELECT,INSERT` and `UPDATE(terminal_receipt)` and checks them during
startup. The initial missing task-specific fault/unknown-effect validation was
addressed with real source-exit, runtime-role unsigned progress, brokered HTTPS
effects and installed authoritative reconciliation cases.

Final source review reports no remaining actionable documented violation. The
optional possible duplicated parent-selection wrappers remain a judgment smell;
the domain parent and revision rules already share one validator, while custody
lookup and replay error handling remain local.

## Spec

Initial review reproduced a same-revision core conflict and task rollback accepted
by parent validation. Shared `require_successor` checks correct this at live,
custody and restore boundaries while preserving dynamic effects/child observations.
Public custody SDK proposals exercise conflicting producer records against the
real retained parent. Final source review reports no actionable slice defect or
scope creep.

The installed run additionally exposed a UUIDv4-only parent field rejecting the
existing deterministic UUIDv5 transaction identity; `TransactionId` now supplies
the correct closed validation. A separate fixture omission and cancellation
polling assumption are retained as failures, not passed product behavior. macOS
AppleDouble packaging metadata caused an earlier Alembic setup error; exact
confirmed metadata files were removed and transfers now disable that metadata.

Review totals after corrections: Standards 0 actionable; Spec 0 actionable.
Reviewers inspected source/assertions and did not independently run Linux tests.

## Validation and limits

Exact execution results are recorded in `../evidence/31/qualification.json` using
`../evidence/31/run-task-lifecycle-linux.sh`. Failed/setup runs remain separately
labeled. The final native candidate passes 239 tests with 556 explicit integration skips
(205.30s); Ruff/format, strict mypy 375 files, imports, frozen lock and contract
verification pass. The final installed cohort passes five cases (609.24s): valid task-terminal
source loss/retry, runtime-role unsigned progress denial, actual brokered unknown
effect hold and same-revision authoritative settlement without redispatch, real
withdrawal compatibility and current-schema disk-loss read-only recovery. A first corrected
retry case already passes real settlement/source-exit/retry/replay/slot reuse;
its following case hit shared fixture teardown, so integrity cases now use
separate authority databases and enrollments. This setup failure is retained.

No provider-owned acceptance/session/authoritative-effect capture, inherited
allocation coverage, complete accounting/child scope, trusted baseline or positive
restored work is claimed. Custody replay still has empty coverage and no baseline
or state root; restored authority stays quarantined. A separate stdout-preserving schema 49 drill passes in 18.66s, measures control
RPO 1.767871s and read-only RTO 11.308559s, and confirms source-volume destruction,
independent-intent survival and disabled fresh work. Local VM component evidence
does not establish reference-host sandbox, workload or release qualification.
