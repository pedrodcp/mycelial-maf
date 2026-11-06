# Ticket 02 code review

User-selected comparison: `git diff 9ae97c11d7b6ce4b3f14b7648a1892a0420c9a61...HEAD`.
Independent fresh-context reviewers checked Standards and Spec separately, with
final code re-review through `9d95c24` on 2026-11-06.

## Standards

The initial review found two security defects:

- HTTP's total deadline was checked only after body chunks. A peer could trickle
  headers indefinitely within individual read timeouts. The real localhost TLS
  regression failed before the fix, taking about seven seconds rather than
  stopping within the five-second request deadline. Cancellable async I/O now
  covers headers/body behind a bounded synchronous bridge.
- Credential-valued calls inside pytest assertions can expose tokens in rewritten
  failure output, including with short tracebacks and locals disabled. Real token
  verification now executes before assertions; only safe result IDs are asserted.

Re-review found a further lifecycle defect in the first deadline fix:
`asyncio.run` waits for default-executor DNS work during shutdown. Both reviewers
independently reproduced requests exceeding the deadline with delayed resolution.
Resolution alone now runs in a credential-free isolated helper process with
bounded output. Cancellation kills and reaps it. The HTTP transport receives
numeric addresses and preserves the original Host and TLS hostname. A stalled
resolver regression verifies denial within the deadline and helper termination.

Final Standards report: **No remaining actionable findings** in the full diff
through `9d95c24`. No material baseline smells identified. The independent
reviewer observed 42 passing tests; its sandbox blocked the localhost listener
for the remaining test. Root and the Spec reviewer ran that test with socket
access successfully.

## Spec

The original review found no ticket 02 scope gaps. Re-review independently
reported the DNS lifecycle defect above; the isolated resolver closes it.

Final Spec report: **No remaining actionable findings** at `9d95c24`.
Cancellation kills and reaps the resolver; requests retain original Host and TLS
identity; address fallback is limited to connection failures before HTTP dispatch.
The reviewer independently ran all **43 service identity tests successfully**,
including stalled-resolver cleanup and real TLS slow-header cancellation.

Application routes, business deduplication, membership, durable registry-driven
revocation and human PKCE/MFA qualification remain in their owning tickets.
The approved strict assertion provider is part of this compatibility profile.
Real issuer/replay qualification results are recorded separately in the ticket;
neither review declares full acceptance IDs, M0 or release qualification passed.

Final review: **0 remaining Standards findings; 0 remaining Spec findings**.
