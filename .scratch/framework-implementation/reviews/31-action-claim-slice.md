# Ticket 31: independently captured broker claims

Scope: pending source relative to `10421f5`, first policy-allowed action claims
without owner-approval consumption. This is an intermediate slice, not whole
ticket completion or action-scope qualification.

## First destination tracer

The approved installed-context broker seam uses actual source TLS PostgreSQL,
current membership/service-token/DPoP queries, distinct producer UID, protected
registered parameters and a real independently served HTTPS effect ledger.
At the destination, before applying the effect, the fixture reads the public
signed journal SDK. It neither fabricates a record nor replaces broker internals.

The genuine behavior red observes the actual effect with zero independently
durable action claims (74.72s, `31-action-capture-red.xml`). The preceding manifest
setup failure remains separately retained: the fixture initially fed decoded JSON
arrays to a strict model requiring tuples; using its JSON parser corrects setup.
The first green passes (92.06s, `31-action-capture-first-green.xml`), including
public restore-prefix verification, absence of parameters/credentials/action-key
content in journals, and exact duplicate behavior after custodian restart.

A generic signed intent binds the action identity and full typed capsule hash.
The source then commits its claim and immutable relay atomically; independent
terminal publication precedes HTTPS. The sole claim uses the existing random
server action UUID in a distinct role, giving stable pre-SQL identity without
minting a credential. An orphan intent remains uncertain; this is not a complete
ledger, trusted baseline or permission to recover/repeat an external effect.

## Independent review and enrollment correction

Fresh Standards review found no confirmed hard defect. It asked whether normal
read-only `inspect` is intentionally available before terminal publication.
The approved design allows safe inspection despite missing journals; its method
documentation now states that uncertain inspection is not a successful claim or
dispatch acknowledgement. The historical `dispatchedAt` field is the source
claim clock and never proves HTTPS or a business effect. Mutation acknowledgements
and dependent sending retain their publication checks.

Fresh Spec review found one P2: an unconfigured caller could pass the unenrolled
prepare check, wait for live membership, and then claim after a concurrent source
enrolled. The eventual send guard denied HTTPS but could not undo the uncaptured
claim mutation. The real two-producer regression reproduces that source claim
(86.23s, `31-action-enrollment-race-red.xml`). It gates unchanged real network
responses and actual custody, not an internal policy or a fabricated permit.

The correction rechecks enrollment inside the owning claim transaction and
propagates custody/profile faults. The corrected cohort passes both real Linux cases (160.59s, `31-action-enrollment-corrected-green.xml`).
An intervening attempt stopped at the existing 80% PostgreSQL disk-pressure gate;
only unused Docker build cache older than 24 hours was pruned (1.099 GB), reducing
the VM root filesystem from 78% to 75% before retrying. The safety limit is unchanged.

## Remaining slice work

Postcommit custody and terminal-marker loss/expiry/concurrency now pass. Legacy
broker and owner-approval compatibility also passes eleven cases (163.33s). Approval consumption and authoritative
effect outcomes require their own capture; no action completeness is advertised.
All restored work remains quarantined. Full ticket validation, updated disk-loss
drill, final review and PR creation remain pending.

## Postcommit custody and terminal-marker recovery

The actual PostgreSQL gate proves independent intent before the claim mutation.
Stopping the real custodian while that source transaction is blocked leaves a
committed claim/relay without terminal publication and sends no HTTPS. Safe
uncertain inspection works. The genuine retry red then returns
`journal_capture_pending` without making publication progress (74.40s).
Publishing the exact retained relay outside SQL, followed by context
reauthorization and a publication-gated read, fixes it (94.90s).
The earlier fixture connection-pool failure is retained separately; the fault
connection now uses a separate bounded pool, leaving the existing observer pool
unchanged.

Expanded characterization terminates the actual source immediately after the real
public custody SDK returns its durable terminal, before the local marker. Original
parameters then reach actual expiry and required cleanup runs. Both concurrent
retry processes are observed at the public custody SDK boundary after validating
the same pending relay and before either RPC is released. They recover the same
independent receipt; no new journal record, source claim, clock, quota charge or
HTTPS effect occurs. Together with destination ordering and the corrected
enrollment race, this cohort passes three cases (241.49s,
`31-action-characterization.xml`).

## Standards

Fresh read-only independent review: no confirmed documented-standard,
security/correctness defect or actionable optional smell. The enrollment recheck
is inside the serialized claim transaction; retry publication uses exact committed
evidence outside SQL and reauthenticates before returning.

## Spec

Fresh read-only independent review: no confirmed actionable defect. The prior P2
is closed in source and by the real enrollment race. Recommendations were to
finish the outage test, qualify concurrent retries/lost local markers and parameter
expiry, and run legacy broker/approval regressions. The first three now have
passing installed component evidence; legacy broker/owner-approval checks also pass eleven cases (163.33s).

Current review totals: Standards 0; Spec 0; no remaining actionable finding on
either axis. These are bounded slice results, not whole-ticket qualification.
