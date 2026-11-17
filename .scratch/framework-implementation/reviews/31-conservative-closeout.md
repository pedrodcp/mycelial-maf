# Conservative ticket31 closeout review

Fixed point: origin/develop at8e221dbe6df0ee27b55b1f841e82145f36e4f492.
Scope: entire implementation branch plus the user-directed conservative contract,
follow-ups41–50 and map changes. Two fresh read-only reviewers inspected governing
standards/specification and critical archive, custody, quarantine, denial,
projection and owning-source paths. No tests were run by reviewers. Neither
review was an exhaustive line-by-line audit of1483 changed files, mostly evidence.
Previous per-slice reviews were not treated as whole-ticket proof.

## Standards

One P2 found: frame reception used a fresh inactivity timeout for every recv,
allowing a socket-group peer to monopolize the sequential custodian before
signature authentication. This violates AGENTS.md resource/time-bound rules.
The real distinct-UID fragmented-header regression failed on the previous image
(10.34s); total header/body receive now shares one monotonic deadline, updates
remaining socket timeout and restores the caller timeout afterward. A finite60s
ceiling also applies when the caller omitted a timeout.

Re-review found the P2 addressed, with no remaining actionable Standards issue.
The header case spends3s receiving the header, then drips the body, so resetting
its budget for the body would fail the elapsed-time assertion. No private key,
received body or arbitrary exception text is exposed. No capture family,
migration, execution authority or positive restore behavior was added.

## Spec

No actionable deviation in the conservative contract/critical paths. Archive
trust/decryption, passive target isolation, hard-false readiness/dispatch/egress,
current retained denial application, shared monotonic prefix and atomic
projection replacement preserve the required conservative boundary. Unknown
obligations/holds remain. Uncovered inventory families route to41–48, epoch/
latest/live closure to49 and positive restored work only to50.

## Runtime evidence and limits

The focused fixed-image run passed five existing custody/record compatibility
cases; two new cases reached successful5s release and authenticated reader use
but exposed a test assumption that the initial journal head was zero. Comparing
actual authenticated before/after head and hash corrects that oracle; the two
corrected cases pass24.28s on the same unchanged imagef81a4f2f. Earlier wrong-oracle
and diagnostic results are preserved. Final native239pass/616explicit skips and the130-case Linux initial result
(118passed/10failed/3errors/0skipped) plus separate serial diagnostics(6passed/6failed/0errors/0skipped)
are recorded separately; original failures remain and no root cause is inferred; review alone proves no runtime or release gate.

Summary: Standards1 P2 resolved,0 remaining actionable; Spec0 actionable in the
reviewed critical paths. No whole A55/A77/A82 or later qualification claim.


## Documentation follow-up after draft publication

One wording issue found: denial cannot establish that retained capture works.
The ticket/design retained-slice status now says partially met with historical
component evidence and current broad regressions unresolved. Conservative
restore14/14 is recorded separately. PR headers now point to draft33; broad
validation remains in progress. This changes no runtime behavior or scope.

The read-only follow-up recheck confirms the exact correction, with0remaining
actionable issues in that wording-only check. No tests or edits by reviewer.
