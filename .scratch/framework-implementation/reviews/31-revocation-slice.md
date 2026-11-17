# Ticket 31 operator-revocation slice review

Scope: `git diff 7f6cd95...527c1e6`; one commit, `527c1e6`.
This is an intermediate slice, not ticket completion or full qualification.

## Standards

Independent Standards reviewer: zero documented-standard violations and zero
actionable smell findings. Reviewed AGENTS.md, CONTRIBUTING.md, agent guides,
GLOSSARY.md and ADR 0002. No checks run by the reviewer.

## Spec

Independent Spec reviewer: one P2 finding. A fresh random transaction ID after
interruption before SQL commit or a duplicate race leaves avoidable unresolved
independent reservations. The approved design requires stable server IDs and
retrying the same transaction identity. Additional fault/restart/race coverage
was required for this new boundary. No scope creep or additional privilege flaw
identified. Broader capture/reconciliation remains explicitly unfinished.

## Correction and validation

Stable UUIDv5 intent IDs bind the exact irreversible denial to authority, stream,
epoch, registered producer and key. Transaction IDs accept canonical UUIDv4/v5;
authority, stream, producer and business-entity IDs remain UUIDv4. Concurrent
callers reuse the same committed relay. No intent grants execution authority.

The regression kills the actual source process immediately after successful
independent intent reservation, then starts a new source process. Before the fix,
retry leaves one unresolved intent (`31-revocation-interruption-red.xml`);
afterward it closes that same intent. Concurrent duplicate source processes
converge on one additional denial/intent/terminal pair. The combined installed
Linux tracer passes in 20.22s (`31-revocation-concurrency-green.xml`).

The Linux image was rebuilt with `tools.service_image.prepare_image` after a
frozen noneditable reinstall. Execute `run-revocation-retry-linux.sh` from this
evidence directory after preparing that image. Native strict mypy and catalogue
compatibility were also run. Final whole-ticket review and full suites remain
pending; these results establish only this local component slice.

## Correction re-review

Both independent reviewers inspected `git diff 527c1e6...e54e3f5` and reported
zero remaining actionable findings. The Spec reviewer confirmed the original P2
resolved and no new correctness/security finding. The Standards reviewer noted
that concurrent process invocation does not deterministically force both calls
past their initial missing-relay lookup; the test proves convergence under
concurrent invocation without proving that particular internal branch executed.
No stronger race-coverage claim is made. Full ticket validation remains pending.
