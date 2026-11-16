# Ticket31 checkpoint capture review

## Schema57 implementation review

Fixed point: `666e7ea`. Two fresh-context read-only reviewers assessed the
checkpoint creation slice, including the new module, migration and frozen backup
catalogue. The normal installed Linux acknowledgement/restart tracer passes
(119.11s); this is component evidence, not complete checkpoint qualification.

Standards: no hard documented-standard breaches or material smell findings.
The prior P1 missing explicit runtime privileges is corrected: runtime receives
SELECT/INSERT and only UPDATE(terminal_receipt), and startup checks those grants.

Spec: no new actionable findings. The prior P2 duplicate prepared insert is
corrected in current source: both proposal and reserved paths recheck the saved
checkpoint under the storage lock before any additional charge or insert. This
matches idempotent publication in `../31-design.md`. Runtime concurrency
verification now passes both installed normal/concurrent cases (237.13s) on
committed source `2c341da`, image `593e05a2`. The fixture's earlier BrokenBarrierError with only
one successful reservation did not prove a duplicate insert. Bounded diagnostics
then identified rate_limited429: two simultaneous validations compete for the
single schema helper. Staggering the second real call until the first has
validated/reserved respects that limit while overlapping both calls before SQL.
The corrected installed red has two reservations and one UniqueViolation
(111.13s) on the earlier image. The Spec reviewer separately clears this final
race scheduling and oracle: identical acknowledgements, unchanged serial retry
and exactly one independent commit before supervisor release are all required.

Both reviewers ran no tests/services and made no edits. Full fault/source-loss,
expiry and compatibility qualification, captured continuation, complete source
coverage and live restored work remain pending.

## Earlier RED tracer review

Baseline: `a8f3af1`. This checkpoint adds only a genuine failing test and fixed
installed supervisor driver mode. Core checkpoint capture is not implemented yet;
no whole-ticket or checkpoint-readiness claim is made.

## Standards

Fresh-context read-only review finds no hard documented-standard violation.
Optional naming and repeated run-and-validate suggestions match existing adjacent
test patterns and do not need abstraction for this one tracer. The corrected
acknowledgement gate is bounded, monotonic and explained. Returned checkpoint
metadata excludes state bytes and credentials. Reviewers made no edits and ran
no tests/services.

## Spec

The initial real Linux tracer fails at missing independent checkpoint control
(109.69s) after genuine worker output is validated/saved as checkpoint state and
the same genuine supervisor handle supplies a conservative stopped return. It
invents no authority, session, receipt, process handle or executed progress.

Review found P2 in the eventual GREEN oracle: reading custody only after
return_pending could allow publication delayed until that later call. The driver
now emits a safe checkpoint_acknowledged boundary immediately after checkpoint()
returns and waits for an explicit release before return_pending. The test verifies
the independent commit and exact public checkpoint metadata while this gate is
still held, then releases and checks stopped pending capacity, restart and no
worker replay. Spec and Standards re-reviews find no remaining actionable issue
within this intentionally RED tracer's scope.

The stricter acknowledgement-boundary RED reproduces the same missing-capture
assertion in109.56s while return_pending remains gated. Its actual result, the
earlier RED and exact source/image/commands are recorded separately in
`../evidence/31/qualification.json`. A passing checkpoint implementation and its
source-loss/outage/authority/retention qualification remain required. Captured
continuation, complete source coverage/baseline/live restored work and ticket31 PR
also remain pending.
