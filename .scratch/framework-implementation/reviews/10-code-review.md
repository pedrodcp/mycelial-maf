# Ticket 10 independent review

Fixed base: `bdf35d10e01112c172faee40a0cbc51ceb84dae9` (merged ticket 09).
Final reviewed implementation: `fd8eeaa49f21906987e377de8909de927b8b1a76`.

Fresh read-only Standards and Spec reviewers independently applied the two-axis
code-review skill to the implementation. Neither reviewer edited the checkout.
Both reviewed the correction independently; each reports **zero residual
actionable findings**. Real-service qualification belongs to the parent run.

## Standards

The initial reviewer found one P2 security-lifetime breach: consumption and
pre-I/O validation used the grant's recorded expiry without applying a tighter
inherited or newly activated `approvalSeconds`. The approved Q4 design requires
inherited tighter bounds to win and security changes to govern fresh operations.

Four real PostgreSQL/owner/HTTPS regressions reproduced the breach at source
`b9b5b339a5cc6084561b23bff415bf5fd97352d9`: inherited/local one-second lifetime at
claim/pre-I/O each allowed a dispatch when the test required denial. The corrected
store clamps authority to the minimum of recorded expiry and original `grantedAt`
plus the current effective lifetime. Broker guards supply validated local/inherited
limits in the same authority-locked transaction and clamp the transport deadline.
No elapsed time is refreshed and already-consumed grants remain spent.

The delta reviewer confirmed the original finding is resolved and found no
additional standards/security concerns or actionable design smells.

## Spec

The initial reviewer reported no actionable mismatch for the scoped P2–P8/X2
requirements: explicit owner commands, exact immutable binding/current policy,
atomic consumption with one claim, duplicate ledger observations and pre-I/O
authority checks. Later production worker and whole qualification gates remain
explicitly outside this slice.

The independent delta review confirmed the effective-lifetime fix and all four
regression scenarios, including retention of terminal consumed authority after
denial. Final result: zero residual Spec findings.
