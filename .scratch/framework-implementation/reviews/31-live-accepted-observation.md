# Ticket 31: retain first live accepted-task observation

Baseline: `5074070`; source reviews updated 2026-11-16. This slice connects live
provider reconciliation to existing typed root-side observation capture. It does
not capture the provider's owning task-acceptance SQL or complete ticket 31.

The new harness runs the real root HTTPS service as independently registered UID
10001, with its own private read-only configuration and producer/socket mounts.
Its allocation issuance and provider claim are independently retained through
normal authenticated APIs. The real addressed provider accepts a disclosed
request and exposes its waiting task. Live reconciliation previously rejects it
with `accounting_observation_reconciliation_required` (red 111.49s). An earlier
missing candidate-limit fixture parameter is retained as setup failure (87.23s),
not product-failure evidence.

The source now feeds the genuine open/uncancelled task reference into the existing
`AllocationObservationCapture`. That path rechecks role-scoped peer authorization,
current membership and source state, retains intent before SQL and requires an
independent terminal before acknowledgement. The original acceptance clock,
minimum spent unit, full reservation and continuation obligation stay intact.
Changed lifecycle/cancellation remains explicitly unsupported for this family;
no settlement or reservation release is inferred. Normal installed behavior,
custodian restart and exact retry pass (first green 118.69s).

## Standards

No documented breaches or actionable baseline smells found. Production retains
the established authorization, typed validation and publication barriers. Fixture
privilege is confined to bounded offline configuration copying: at most 128
regular non-symlink files/16 MiB, no network and no custody/producer-key mounts.
The setup process has only the capabilities needed to read its fixture owner's
private configuration and set the registered UID. Runtime services retain dropped
capabilities and read-only mounts. The default service fixture path is unchanged.

## Spec

No actionable slice defects or scope creep found. Configured `WorkClient` reads
validate provider/request/task identities, and accepted terms are checked against
the allocation binding. Existing observation capture retains exact independently
validated issue/claim prerequisites and terminal-before-acknowledgement ordering.
The first accepted task remains charged and held. The review explicitly separates
later settlement/continuation transitions, provider-owned acceptance capture,
complete scope/baseline and restored authority from this bounded observation.

Review totals: Standards 0; Spec 0. Reviewers inspected source and assertions; they
did not independently execute the installed cohort.

## Reproduction and limits

Use `../evidence/31/run-accepted-reconciliation-linux.sh` after frozen package
reinstall and an installed image rebuild. Candidate image:
`sha256:ad51c9dad206e3ef07c30cc6e4210c7f1cb989808ffa7b1bcc89b15cb7afb7f1`.
The expanded installed runner covers actual source death after independent
terminal publication but before local progress, pending publication denial,
custodian restart/retry, owner-as-peer denial, real task cancellation denial and
the existing real withdrawal regression. The expanded cohort passes (2 cases, 265.93s). The full native suite passes
239 cases with 554 explicit opt-in integration skips (205.32s); Ruff, strict
mypy (372 files), imports and contracts pass. Exact commands and results are
recorded in `../evidence/31/qualification.json`.

No complete accounting/child capture, trusted baseline, positive restored work,
production OIDC, reference-host sandbox, workload or release qualification is
claimed. All restored authority remains quarantined. No hosted Actions ran.
