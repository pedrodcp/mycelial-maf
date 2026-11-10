# Ticket 20 independent code review

Base: `0b6aea04cad7d00c754bfa826bd32009098dda9c` (integrated ticket 19 / PR #20).
Diff: `git diff 0b6aea0...HEAD`; initial implementation `1826eb1`,
review corrections `a07e058`. Two fresh-context parallel reviewers were required
by the invoked implement/code-review skills. Static review is separate from
runtime evidence and does not establish release qualification.

## Standards

Initial review found no documented standards violations. One optional
Repeated Switches / Duplicated Code judgement concerned role time classification
in runner, service and launcher. Corrected with `worker_limits.decision_seconds`,
while each supervisor retains independent timer enforcement.

Final independent report through `a07e058`: no remaining documented standards
violations or actionable code smells. Failed raw output is removed from
`ProcessOutcome`; policy errors fail closed, approval precedence is retained,
and compatibility tests distinguish independent stopping from capacity claims.

## Spec

Initial P2: the approved policy design requires allow/deny/require-approval and
bounded evidence, while the first schema/consumer supported allow/deny only.
Corrected: fixed output permits `require_approval` and optional bounded scalar
evidence; the consumer preserves approval requirements and cannot override deny.
Real PostgreSQL precedence cases cover both rule effects and check effects.

Initial verification gap: only unavailable-launcher occupancy preservation was
tested at the decision ledger. Added successful reconciliation tests for started
and never-started rootless workers through real mTLS and PostgreSQL. They verify
capacity release, stale-holder denial, spent invocation retention and delayed-launch
fencing. Added real owner revocation during ranker execution.

Final independent report through `a07e058`: no remaining actionable Spec findings.
The implementation remains within the user-approved installed compatibility scope;
final validation and later integrated qualification are distinct obligations.

Summary: Standards 0 remaining findings; Spec 0 remaining findings.
