# Ticket 31: accounting issuance slice

Frozen fifteen-file candidate: index diff from `66840db`, exported to
`/private/tmp/31-v38-index-candidate` before separate v39 work began. These are
independent slice reviews; final whole-ticket review remains pending.

## Standards

No documented-standard breach. One judgement finding: possible Duplicated Code /
Feature Envy in `AllocationCapture._admission`, which shares private `_scope`
checks but counts held rows without legacy `_close_elapsed`. Captured admissions
can conservatively return 429 after unclaimed allocations expire. This is an
explicit safety limitation until closure capture is implemented: preflight cannot
silently release reservations before independently capturing that transition.
Shared owning admission/closure behavior remains follow-up work within ticket 31.

## Spec

No actionable implementation findings in this issuance slice. Independent review
confirmed pinned identity/clock/revisions, atomic allocation/usage/relay, terminal
before acknowledgement and fresh claim, exact retry, preserved unknown acceptance
and held reservations, unchanged authentication and no completeness claim.
Interruption, pending-publication claim denial and enrolled-profile omission still
need behavioral evidence. Non-goal-plan capture deliberately denies until covered.

## Validation

The installed baseline first encountered two fixture failures (75.29s and 73.08s):
timestamps needed contract `Z`, then the proposed 60-second acceptance window needed
legitimate owner activation before creating the goal. Those are separately named
setup evidence, not feature reds. The actual behavior red observed one charged
unit and held unknown reservation but zero independent accounting commits
(79.93s). The implementation then passes the same tracer (83.97s), including real
network membership and a separate UID source, exact replay after custodian/source
process restart, unchanged quota on replay, and exhausted new-request denial.

The isolated v38 snapshot passes Ruff, formatting and strict mypy (322 files),
plus frozen catalogue compatibility (one case, 1.71s). Only this coherent candidate
was installed and built in Linux; unfinished v39 migrations were excluded.
Raw logs/XML are in `evidence/31/`. Local component evidence establishes none of
the later workload/sandbox/reference-host release gates. No whole-ticket pass.

The next installed characterization passes on frozen v39 (one selected case,
91.23s): observe the independently signed pending first plan while allocation SQL
is blocked, kill the exact source container before releasing its SQL gate, observe
the backend and allocation/relay disappear and the goal record roll back exactly,
then retry the unchanged binding. The first identity, issuance clock and record
hash survive; one charge commits and a further fresh process replays without any
additional quota charge. Separate parameterized authority fixtures prevent a new
journal from replacing another case's enrolled profile. No production correction
was needed for this characterization; it is not presented as a new red/green.

Post-commit publication outage characterization also passes (one selected case,
93.72s): pause custody while the real source SQL is gated, allow its charge and
allocation/relay to commit, then observe the failed publication acknowledgement.
A genuine provider's public claim is denied while terminal custody is pending;
the source still holds the unknown reservation and cumulative charge. Restarting
custody and retrying finishes the exact first transaction without another charge,
after which the current-authority provider claim succeeds. Unknown acceptance
remains unknown and held. No runtime correction was needed for this additional
fault verification.
