# Ticket 19 local qualification observations

Date: 2026-11-10

This records failed/interrupted component runs; it does not declare any integrated
acceptance or release gate passed. Original no-locals outputs are retained under
`../evidence/19/`.

## Unconfirmed setup observations

During early delegation fixture setup, one matrix observed `unauthenticated` and
an isolated flow observed `transport_unavailable` while creating the original
accepted parent. Later setup completed successfully. The causes remain unconfirmed;
no authentication, membership, policy, token or acceptance requirement was relaxed.
The existing [401 follow-up](local-qualification-401.md) and
[ticket 18 observation](18-admission-status-uncertainty.md) remain separate historical
observations; this run does not establish a common cause.

## Confirmed runtime corrections

- Exact original-authority checks could exceed their five-second freshness window
  across three retained origins and bounded schema validation. All exact authority
  read/claim operations now use fan-out four under one monotonic five-second
  token/HTTP deadline; admission rechecks the same permission after application
  schema validation. No origin or exact binding is omitted and expiry is unchanged.
  The multi-original native regression fails with `authority_expired` before the
  fan-out change and passes afterwards, including revoked-authority denial.
- Withdrawal RPCs returned 503 because the agent runtime lacked privileges on the
  bounded `control.publication_usage` accounting table. The explicit runtime grant
  now includes SELECT/INSERT/UPDATE, with no delete/schema privilege. Database
  failures in the long-lived descendant driver become retryable service faults.
  The eight-case real Linux delegation matrix passes after that correction,
  retaining the original 25-second stopping observation bound.

Temporary diagnostics used fixed fault codes and synthetic public control state;
they were removed from production source. No secrets or raw application payloads
were logged.

## Fixture/assertion corrections

Earlier runs exposed a timestamp missing `Z`, a root outstanding cap of four that
prevented the intended final-unit race, missing candidate configuration, and an
assertion expecting a private error instead of the public normalized conflict.
The lost-reply injection occurs after actual acceptance; the broker correctly
returns uncertainty, so the test asserts injection and persisted recovery rather
than expecting a transport exception. Retry explicitly names its eligible provider.
Withdrawal before acceptance fences a delayed original; withdrawal after acceptance
preserves the task and requires a separate cancellation, as T10/G11 require.

A deliberately stopped fixture service is restored in `finally`, preventing outer
cleanup from hiding the original failure. The final test-only change captures held
reservations after an outage: an older retry may already be authoritatively settled,
while the parent and newly accepted child must remain held. Independent root
bookkeeping may settle within five seconds after provider stopping is known. The
stronger earlier assertions also passed in the complete eight-case matrix; this
change describes valid asynchronous outcomes rather than changing runtime behavior.

The initial sandboxed native suite had five loopback bind `PermissionError`
failures. It was rerun with local loopback permission; all 184 tests passed. The
224 opt-in integration skips remain explicit. No product workaround was added.
