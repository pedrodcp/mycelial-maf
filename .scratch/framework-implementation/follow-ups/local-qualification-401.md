# Intermittent local policy authentication rejection

Type: research
Status: needs-triage
Observed: 2026-11-07
Scope: local PostgreSQL/Keycloak component qualification; root cause unconfirmed.

A normal ticket-13 regression run at source `feb4975` passed 23 work checks,
14 disclosure checks, 16 goal checks, 22 approval checks and 22 broker checks,
then policy had 13 passes and
one unexpected HTTP401 at
`test_method_and_handler_activation_pin_exact_identity_without_executing_code`
while registering an immutable replacement definition. No token, proof, key or
credential was recorded. The production verifier and retry behavior were unchanged.

The affected public SDK/API case passed 40 isolated repetitions. The complete
surrounding policy sequence, with that case repeated 40 times, passed 53 diagnostic
cases. Secret-free server probes recorded only the expected deliberate
`principal_not_authorised` denials, with 300-second token lifespans; no unexpected
denial recurred. These probes ran in a separate debug image and do not replace
normal-source qualification. A clean normal policy cohort subsequently passed all 14 checks; the
final qualification/PR records that outcome separately.

This is not established as fixed. Preserve the first failing JUnit report and the
separate diagnostic results with ticket 13 evidence. If it recurs, capture only
fixed verifier denial categories, bounded timing deltas and the case context.
Do not log raw tokens/claims/headers, weaken token/proof verification or retry an
uncertain protected action. First distinguish issuer lifetime/binding, replay,
principal-state transitions and local timing. This note adds no dependency to the
approved 40-ticket graph and does not assert production or release qualification.
