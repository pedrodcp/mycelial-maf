# Ticket 31: provider-owned first task acceptance

Baseline: `fcdf107`; reviews updated 2026-11-16. The approved WorkClient API and
installed JournalClient seams now exercise a provider's owning acceptance, rather
than treating its root allocation claim or a later root observation as acceptance.
This slice does not complete ticket31 or declare any captured scope complete.

A real provider acknowledged an accepted waiting task with no independently
retained acceptance (red 103.55s). A typed first plan now reserves the original
server task identity, request/terms/claim digests, original clocks and policy/limit
bindings before acceptance SQL. The source repeats online root claiming,
disclosure and all final admission checks, commits task/decision/immutable relay
atomically, and publishes before acknowledgement or dependent task use. The
terminal records the actual acceptance clock/revision/hash without private terms,
inputs, contract bodies, credentials or raw policy rules.

Permanent source enrollment pins the profile to actual agent/owner/network SQL
identity. Role grants allow only enrollment/relay insertion and terminal-column
publication. Provider request/task/input, continuation/worker and owner-read paths
check signed publication; mandatory stopping remains outside that gate. A bounded
pending publisher runs after required expiry. Schema 50 freezes the catalogue pair
and explicitly excludes source progress from archives.

## Standards

Fresh Standards review found no actionable documented-standard breach or baseline
smell. It checked constrained grants/immutable triggers, profile/source binding,
repeated admission checks, source-only classifications and fresh-use barriers.
The fault harness preserves UID 10001, read-only configuration, dropped capabilities,
seccomp and independent custody mounts. Fixed selected entrypoints call the real
custody SDK before actual process exit or a bounded 45s pause; no receipt, task or
transaction result is fabricated.

The follow-up review clears the cold-restart correction: obtaining a scoped token
through the protected client outside SQL populates trust through existing
revocation checks; the locked scope check, root claim and final checks remain.

## Spec

Fresh Spec review found no actionable runtime defect or scope creep. The plan
retains the first task across changed random proposals, rechecks enrollment under
the final storage lock, and cannot turn an intent into a task. Typed custody and
read-only replay verify the exact plan/outcome linkage. Empty coverage, baseline
and state-root absence remain explicit.

Validation exposed two corrections. The initial installed candidate published
acceptance but the journal reader rejected the new `work_tasks` family
(118.29s); its closed reader allowance now follows the signed typed record checks.
The source-exit tracer then declined a valid pending request on cold restart
(121.26s). Source inspection found the outgoing trust cache initially empty before
the locked pre-claim scope check. Admission now obtains fresh outgoing token trust
outside SQL before that unchanged check. Issuer unavailability leaves the request
pending; it does not invent a policy denial or acceptance.

Review totals after corrections: Standards 0 actionable; Spec 0 actionable. Reviewers
inspected source/assertions and did not independently execute the installed tests.

## Validation status and remaining work

The corrected normal acceptance/journal-read/custodian-restart/replay case passes
121.82s. The six-case normal, real policy withdrawal after intent, pending read
barriers and source exits at intent/SQL/terminal boundaries pass (669.39s).
The final native suite passes 239 tests with 562 explicit integration skips
(177.77s), with Ruff/format, strict mypy 380 files, imports, contracts and frozen
lock checks passing. The affected legacy/root cohort passes six cases (362.35s), including the
original 15s approval window. The first compatibility candidate expired that
approval; limiting initialization to an empty trust cache avoids a redundant
issuer exchange while preserving all actual-request and locked checks. Final
optimized warm acceptance/cold source recovery/policy withdrawal passes three
cases (284.48s). The schema50 disk-loss drill passes in 14.78s: control RPO 1.485293s,
read-only RTO 8.634877s, actual source-volume destruction, independent intent
survival and disabled fresh work. Exact
commands, failures, final results and skipped checks are recorded in
`../evidence/31/qualification.json`.

Combined approval consumption/task acceptance remains explicitly unavailable in
this new family, with no uncaptured fallback. Broader provider lifecycle/session,
negative-decision, child/delivery/accounting capture, real custody-outage and
concurrent enrollment/retry qualification, complete scopes, trusted baseline and
positive restored work remain pending. Local component evidence establishes no
production OIDC, reference-host sandbox, workload or release qualification.
