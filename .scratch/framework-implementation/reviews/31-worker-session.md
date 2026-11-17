# Ticket 31: supervisor session replacement

Baseline: `cc8f140`; reviewed 2026-11-16. This slice captures a replacement
channel on the original capability job, preserving its deadline and capacity.
It does not complete ticket31 or any whole evidence scope.

A genuine installed supervisor acquired its real coordinator, prepared a captured
job, then reached `worker_session_replacement_capture_required`409 (red132.03s).
The same driver now replaces the channel, proves the old opaque token403 and the
new token authorized, and reads independently retained evidence (first green128.46s).
The driver calls the existing public supervisor SDK using protected source
configuration/credentials under UID10001. It adds no HTTP endpoint, mocked authority,
fabricated credential or worker execution. Raw tokens/verifiers never leave runtime.

The typed plan pins original job/attempt/result/supervisor identities, initial launch
and last committed generation hashes, exact old session/job CAS, current policy/limits,
one first next-session identity and the unchanged original clock. The owning source
repeats current channel and live authority checks around custody. Generation/verifier
change and bounded immutable relay commit atomically; signed terminal publication
precedes returning the new opaque channel. Custody and replay require exact parent
links and reject generation gaps/forks or reused public session identities.

Every retained replacement receipt pair is authenticated before fresh source use,
not just the latest. Current source is joined to the original launch and latest
observed replacement after-hashes. The unchanged signed v52 launch DTO remains
frozen; its guard admits a later generation only through this authenticated history.
Mandatory interruption runs before pending publication. A historical publisher
never creates a new token/job/process or releases an unknown hold. Schema53 pins
relay keys and allows only read/insert/one-way terminal-column progress. The new
source-only catalogue excludes capture progress from restored execution authority.

## Standards

Fresh-context read-only review found zero actionable documented-standard breaches.
An optional duplicated parent-head traversal heuristic is not a violation: custody
and restore have different ledger adapters and share the pure parent validator.
A later suggested test race was withdrawn after tracing the public task-read guard:
`recovering` cannot be returned while a replacement terminal is pending. Keeping
that assertion therefore detects premature acknowledgement rather than masking it.

## Spec

Fresh-context read-only review found zero actionable Spec/security findings. It
checked initial/previous parent joins, repeated authority and exact CAS, atomic
verifier/relay publication, full history rather than latest-only trust, no secret
retention, original deadlines/holds, and interruption before historical publication.
Reviewers inspected source/assertions and did not independently run the tests.

## Validation and remaining work

Native239 passes/577 explicit integration skips199.38s. Ruff/format, strict mypy393
files, imports, contracts and frozen lock pass. Frozen catalogue compatibility
passes1.75s. All six installed normal, two-step generation chain, concurrent exact old-channel
attempts, live publication pause and before/after terminal source-exit cases pass
770.88s. Original job/generation identities and holds survive without token or
process reissue.
The first affected compatibility run stopped before session replacement:
disclosure preflight returned temporarily_unavailable503 (103.69s), leaving two
selected cases unrun. The unchanged rerun at `134c0e1` passes all three selected
legacy replacement/first-launch/source-loss cases in 426.61s. The same image and
original deadlines were retained. No deterministic reproduction or cause was
established, and no code fix is claimed. Both failed and passing evidence remain
separate. The repeated schema53 disk-loss drill also passes (21.61s): control
RPO2.030834s, read-only RTO11.574164s, independent intent preserved after source
volume destruction and fresh work disabled. This is local component evidence.
Exact commands/configuration/results and skipped checks are retained in
`../evidence/31/qualification.json` and `../evidence/31/run-worker-session-linux.sh`.

Worker stop/revocation/outcome and other roles/job generations, checkpoint
continuation, broader child/delivery/inherited accounting, complete scopes,
fenced baseline/latest-state replay and positive live reconciled restored work
remain pending. Source checkpoints still advertise empty coverage and no baseline
or state root. No production OIDC, reference-host sandbox/workload/release or
full-work recovery bound is claimed.
