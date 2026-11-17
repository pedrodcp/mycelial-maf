# Ticket 31 inline deletion observation review

Scope: `git diff e54e3f5...59e1571`, commit `59e1571` only. This is an
intermediate inline-content slice, not complete source capture or ticket readiness.

## Standards

Fresh independent reviewer: zero actionable documented-standard violations or
heuristic smells. Read-only review; no tests run by the reviewer.

## Spec

Fresh independent reviewer: one P1 finding at `retention.py:406`.
`poll()` synchronously publishes up to 64 obligations before `_poll_local()`.
A custodian accepting connections without replying delays already-due cleanup
until the socket timeout, potentially repeatedly across a batch. Catching the
failure afterward does not satisfy the expiry exception. The immediate
connection-failure test did not exercise this condition.

Supporting requirement: `31-design.md:237-241`: "A journal failure must not revive
access or delay an already-required expiry."

No other within-slice omission, incorrect behavior or scope creep was reported.
The issue was reproduced with a real kernel-stopped custodian: payload removal
and its SQL proof remained absent after two seconds (69.26s overall tracer).
The correction is validated and independently re-reviewed below; no whole-ticket
review or qualification is claimed.

## Correction direction

Keep custody RPCs outside the cleanup loop, including subsequent cleanup batches.
Use a separate fixed publication task and explicit bounded maintenance SDK for
retrying actual immutable removal proofs. Local profile or enrollment failures
must surface only after required cleanup has proceeded. Persist publication
progress after verified terminal receipts; keep failures visible.

Any obligation published after removal is reconstructed from authoritative
retained bounds and the observed SQL proof. It does not establish independently
pre-existing intent. Coverage remains empty and restored authority quarantined;
first-collection, policy-floor and other owning write capture are still pending.

## Correction validation and independent re-review

Cleanup and custody publication now run independently. The explicit bounded
`publish_recovery()` SDK and fixed server task publish only observed SQL proofs;
`poll()` performs no custody RPC and reports local evidence gaps after cleanup.
A paused custodian no longer delays required removal or its exact quota accounting.

The installed Linux cohort passes all three online, outage and kernel-stopped
cases (82.80s). The earlier attempt passed two cases but failed during unused
identity-server setup; its raw output is preserved separately. These direct SDK
checks now use the existing real TLS PostgreSQL-only fixture and do not claim
production OIDC qualification. All proof, provenance, quota and role assertions
remain intact. Six affected source/test/helper files pass Ruff and strict mypy.

Two fresh reviewers inspected the correction independently. Standards: zero
actionable findings. Spec: zero actionable findings; the original P1 is resolved
across later cleanup batches by the separate publisher task. Reviewers ran no
tests and made no whole-ticket acceptance claim.
