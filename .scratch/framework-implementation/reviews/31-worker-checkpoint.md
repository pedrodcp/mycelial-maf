# Ticket31 checkpoint capture RED tracer review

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
