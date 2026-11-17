# Ticket 31: authenticate retained allocation observation receipts

Baseline: `7315115`; source review updated 2026-11-16. This is a bounded
receipt-integrity slice; whole ticket 31 remains in progress.

The actual producer exits after provider-decline SQL and before independent
terminal publication. Under its real runtime database role, a changed local
terminal marker previously exposed zero outstanding reservations (red 74.86s).
The stronger installed regression configures one outstanding slot and observes
a real second allocation acknowledgement while the earlier release remains
independently pending (red 71.41s). Custody, keys and original decision clocks are
unchanged. The first-issuance probe instead meets an existing independent
custodian denial; its failed expectation is retained as characterization, not
evidence of an unauthorized provider claim. The earlier timestamp failure is
fixture setup only.

Both observation receipt signatures are now verified against the protected
profile. Existing `AllocationObservationTransactionState` validates exact
decision binding, deterministic transaction, phases, pairing and increasing
sequence. A shared parser serves both the single-allocation guard and a single
bounded per-goal history query, without per-row SQL or custody RPCs under source
locks. Planner release preserves uncertainty on verification failure while
allowing mandatory expiry. No original decision, spent charge or independent
pending transaction is replaced.

The corrected installed cohort passes both issuance-denial characterization
and observation admission/bookkeeping denial (2 cases, 147.72s), including
custodian restart, unchanged source reservation/decision, unchanged cumulative
usage and unchanged independent prefix/pending transaction. The affected installed
observation crash/outage/restart/planner and live-provider reconciliation cohort
also passes (2 cases, 192.88s).

## Standards

No documented-standard violations or actionable baseline smells found.
The implementation reuses established receipt verification and typed validation;
the goal scan is bounded and explains conservative capacity/expiry behavior.
The fixture confines SQL changes to two fixed table choices and binds the
allocation ID under the actual runtime role. The regression exercises public
installed SDK behavior after source exit and custodian restart, and explicitly
accepts the existing safe issuance denial.

## Spec

No missing slice requirements, scope creep or apparent implementation errors
found. Typed validation checks exact transaction/decision bindings and receipt
pairing; signatures are authenticated. The immutable v0044 trigger already pins
goal/allocation/transaction identity. The full per-goal scan prevents later
records hiding older invalid progress. Planner handling retains occupied steps
on verification failure without blocking required expiry.

Review totals: Standards 0; Spec 0. The two reviewers independently inspected
source and assertions; installed tests were run separately by the implementer.

## Reproduction and limits

Use `../evidence/31/run-accounting-receipts-linux.sh` and
`../evidence/31/run-observation-receipt-compatibility-linux.sh` after frozen reinstall
and `tools.service_image.prepare_image(image="mycelial-backup-compat:local")`.
The candidate installed image is
`sha256:5531d3eede0e203124bfda3e53260fc1122f3763730671fd70d6618e468dba45`.
The runner uses the existing four-vCPU/six-GiB local Linux compatibility VM,
CPython 3.14.7, TLS PostgreSQL, actual online membership and independent custody.

Native full-suite collection completes with 234 passes, 552 explicit integration
skips and five localhost-bind `PermissionError` failures inside the Codex sandbox
(171.04s). Rerunning exactly those five with local network access passes (13.55s).
Ruff format/lint, strict mypy (371 files), imports and contracts pass. Exact raw
JUnit is retained as deterministic `.xml.raw.gz` where readable XML normalizes
trailing whitespace. Exact build, native and installed compatibility commands/results are recorded in
`../evidence/31/qualification.json`.

Complete owning capture, trusted baseline/completeness, accepted-task lifecycle
and live recovery reconciliation remain pending. This establishes no accounting
scope completeness, fresh restored work, production OIDC, reference-host sandbox,
workload or release qualification. No hosted Actions were dispatched.
