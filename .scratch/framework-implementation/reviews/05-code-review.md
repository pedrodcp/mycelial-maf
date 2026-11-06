# Ticket 05 review

Fixed point: `5ead0107e8a6845bd90f049b7573474fe3aaf711` (`develop`, user-approved
before implementation). Originating ticket: [05 — Enroll agents and discover
exact capabilities](../issues/05-membership-and-directory.md).

The implement skill requested TDD at approved boundaries and final code review.
Separate fresh-context Standards and Spec agents reviewed the complete diff,
then independently followed up on publisher quotas, ingress limits and guidance.
The reviews use the repository instructions, contribution/agent guides, approved
specification, v1 contracts and the code-review skill's judgment-call baseline.

## Standards

The initial review through `3d43ec1` found no actionable Standards findings or
judgment-call smells. Follow-up inspection of the authenticated publisher quota
transactions, grants, readiness and documentation identified one stale sentence
in the service guide saying all HTTP mutation routes remained unavailable. The
guide now describes the implemented network routes and links their concrete
configuration. Other stale future-boundary wording was corrected with it.

The final ingress follow-up reports **zero actionable Standards issues**. Large
body reservations are acquired before buffering, actual bytes exceeding declared
length are rejected before copying, reservations release in `finally`, and public
and control budgets remain separate. The public regression fills eight large
upload slots, denies the ninth and preserves control admission. The reviewer
also confirmed the documentation contradiction is corrected.

Follow-up review of the reproduced near-1-MiB SDK publication timeout also found
zero actionable issues in the bounded transport correction. Only the network
request leg opts into a ten-second total deadline; existing identity transports
retain five seconds. Connect/pool limits remain 2/1 seconds, finite executor
permits and cancellation remain enforced, and no server/schema limit changes.

## Spec

The initial review through `3d43ec1` found no actionable Spec findings within this
ticket's slice. Quota follow-up confirmed authenticated identity selects the
publisher budget; admission charges records, immutable bodies and command
receipts/results atomically, with rollback and committed-retry behavior retained.
Network-only runtime grants and readiness checks include the new counter table.

The final ingress follow-up reports **zero actionable Spec issues**. Separate
large-body admission and existing active/execution limits bound retained request
work, including disconnects, errors and timeouts. Current guidance distinguishes
implemented admission/discovery from later live authority, worker and release
qualification. Independent source review is separate from runtime evidence.
The Spec reviewer also confirmed the network deadline correction matches ingress
bounds, while noting token acquisition is a separate bounded identity operation.

Both reviewers reconfirmed **zero actionable findings** in candidate `c217544`,
including the 256/257 reason-code boundary and two concurrent endpoint
publications at one expected revision producing one commit and one conflict.
They verified diagnostic cleanup and full workflow restoration.

## Verification

The full local frozen checks at `1e9bf5c` with quota, ingress and network deadline
changes pass **116 tests, 44 explicit opt-in skips** (61.63 s). Ruff formatting/lint, strict mypy across 64
source files, import boundaries and all contract/OpenAPI/specification verifiers
pass. Frozen wheel/source builds pass; the wheel schema matches the authoritative
source exactly, migration `v0002.py` is included, and private runtime/cache/key
paths are absent from both distributions.

At `3d43ec1`, the [Linux service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42216788103)
passes **12/12**, zero skips (434.497 s): seven service foundations and five real
network PostgreSQL/Keycloak cases, including native CLI, denials, concurrency,
restart, paging and DML-grant recovery. The additional publisher-quota case and
final source qualification are recorded below and in the ticket Answer.

At `c217544`, [Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294584)
passes. [Real identity qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294585)
passes **31 tests**, zero failures/errors (191.422 s); 13 service/network cases
are explicitly skipped only in that separate job and run in the service job.

The [final service run at c217544](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294582)
passes **13/13**, zero failures/errors/skips (624.497 s), including publisher quota
exhaustion/isolation, committed retry and concurrent endpoint revision fencing.
The [pre-fix regression](https://github.com/pedrodcp/mycelial-maf/actions/runs/42221466768)
reproduced a missing quota refusal after the SDK transport correction. The same
case passes with atomic publisher counters. Temporary diagnostics are removed;
the full native-keyring/service workflow is restored. Only evidence/tracker
documentation changes follow the qualified code/test candidate.

Standards: **0 remaining actionable findings**. Spec: **0 remaining actionable
findings** within ticket 05's approved scope. Neither report establishes full
integrated acceptance or a release qualification gate.
