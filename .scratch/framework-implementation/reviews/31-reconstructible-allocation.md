# Ticket31: recoverable allocation capture review

Fixed point: `36dc19d`. Reviewed the work-in-progress diff in
`recovery_journal.py`, `recovery_accounting.py`, the existing accounting
integration tracer and its producer fixture. Read-only reviewers used separate
fresh contexts. This is a capture prerequisite, not whole-ticket review or a
source-completeness claim. Documentation/evidence updates describe these limits.

## Standards

Documented hard violations: none found in the bounded diff. The changes preserve
legacy plan/capsule shapes, validate new facts against the closed allocation
binding contract, bound numeric values, recheck pinned facts before source SQL,
and preserve accounting uncertainty. No tooling-enforced findings reported.

Heuristic smells: none material enough to recommend refactoring.

The initial docstring was too broad about excluded definition names/versions.
It now distinguishes excluded descriptive limits metadata and configuration
bodies from permitted contract references. The safe binding itself does not
warrant removal. Standards sources included AGENTS.md, CONTRIBUTING.md,
docs/toolchain/README.md, specification security rules and the approved journal
design. No integration tests were run by the reviewer.

Focused follow-up: both name/version fields now enforce the frozen control
catalogue's2048-byte UTF-8 bound and NUL exclusion after contract validation.
The public source SDK denial cases check that invalid names consume no allowance
or journal record. No material issues found in this addition.

## Spec

No missing requirement found within this bounded prerequisite. The subtype
retains exact binding and named numeric limits; union-typed signed envelopes
and persisted relay parsing preserve those facts. First-plan lookup and source
CAS preserve frozen retry identity, accounting and clocks. Legacy plans retain
their original serialization and timestamp behavior.

Full replay, complete capture/epochs and live reconciliation remain explicitly
pending. This is consistent with ticket31's scoped acceptance statement.
A82 requires that restore cannot erase later effects or reset uncertain accounting.

No unasked implementation scope found. The optional legacy producer image
supports accepted-contract compatibility without changing production admission.
No actionable incorrect implementation found. The commit binding includes the
subtype's complete serialized facts, satisfying the design's exact intent hash
and transaction binding requirement. Source SQL rechecks binding, numeric limits,
revisions, inherited-limit digest and allocation-record digest before charging.

An initial privacy concern about raw contract names was withdrawn after checking
the existing frozen catalogue: identity strings are bounded raw references,
not hashes. The new model now applies the same size/NUL restrictions explicitly.
The focused follow-up found no actionable issue and confirmed validation precedes
custody reservation and charging. No integration tests were run by the reviewer.

## Result

Standards:0 material findings. Spec:0 actionable findings. No broader capture,
restore readiness, final integrated validation or whole-ticket completion is
established by this bounded review. Runtime results live separately in
`../evidence/31/qualification.json`.
