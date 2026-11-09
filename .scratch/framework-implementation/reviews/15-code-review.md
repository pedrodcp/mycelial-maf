# Ticket 15 independent code review

Fixed point: `71c85063f721eef47abd10340b610bc2c35c8859` (merged ticket 14).
Command: `git diff 71c85063f721eef47abd10340b610bc2c35c8859...HEAD`.
Separate fresh-context Standards and Spec agents reviewed the committed change.
Final runtime source: `4cf6b23`.

## Standards

Initial review at `7806534` found a P1 queued-action race: a valid action followed
by an invalid frame stopped the worker but left its queued action visible to the
runtime broker. The real rootless regression reproduced one callback where zero
were permitted. At `f4c65a6`, supervisor stopping fences action authority before
engine control; queued actions are suppressed and the runtime must obtain a
single-use, exact-sequence launcher admission before invoking its guarded broker.
An admitted in-flight effect remains distinct from a new action after stopping.

The same review found a P2 shutdown-bound violation: independent engine command
timeouts could exceed the specified five-second cooperative/five-second force
and observation budget. The fix shares a monotonic deadline. Re-review identified
that waiting for the launch lock also needed to consume that budget; `4cf6b23`
starts the deadline before bounded lock acquisition and passes it through engine
controls. Creation/start also share a five-second budget.

Final independent report: **zero remaining Standards findings** at `4cf6b23`.
No actionable optional smell findings remain.

## Spec

Initial review found a P2 test-evidence defect: host/cross-job/credential denial
assertions used absent placeholder paths and an unset environment value. The
revised test provisions an actual private host file, actual launcher client key,
synthetic parent environment credential and another live job's staged private
input. The hostile worker tests their exact inaccessible locations. Decision-role
action denial and uncertain-launch restart cases are also covered.

The Spec reviewer independently confirmed the shared stop-budget issue and its
lock-wait correction. Final independent report: **zero residual actionable Spec
findings** at `4cf6b23`.

These source reviews do not establish deployment or release qualification. Exact
component test outcomes, configurations and remaining gates are recorded in the
[ticket](../issues/15-restricted-linux-workers.md), [PR body](../15-pr.md), and
[evidence](../evidence/15/qualification.json).
