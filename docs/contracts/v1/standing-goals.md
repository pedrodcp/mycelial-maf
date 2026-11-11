# Standing goals and allowance renewal

Ticket 24 connects the existing `RenewalPolicy` / `RenewalRecord` contract to
owner definition activation and the installed root controller. Renewal remains
disabled unless an owner registers and explicitly activates an exact policy.
Registration alone grants nothing. Use the existing policy HTTP API, `PolicyClient`
and `mycelial definition register` / `activate` / `revoke` commands. A policy must name
the owning agent, owner and an existing standing goal. Finite and foreign goals
are rejected. Selecting another policy for the same goal replaces the controller's
selected reference; older activation history remains visible, but is not a
second renewal source. Exact revocation or unavailable policy bodies deny renewal.

## Root accounting compatibility boundary

`RenewalStore.process(identity, goal_id)` is an installed controller seam, not a
new wire operation. It requires current owner read and goal-management authority.
`RenewalStore.history(identity, goal_id)` exposes the latest 100 immutable safe
accounting records under current owner read authority. The normal goal API/SDK/CLI
continues to show cumulative budgets and manual ceiling changes. This ticket does
not enable production evidence adapters or wire-selected planners.

Activation records the latest interval already due, so a newly activated or
changed policy cannot replay pre-activation periods. A later call processes only
the latest due interval, with a durable unique `(goal, policy digest, interval)`
record. Same-interval retries return that original record, even after subsequent
spending. The caller supplies neither time nor a proposed accounting body; there
is no conflicting body to accept. Downtime never creates one top-up per missed
interval. No spending between intervals means no accumulation.

For request and revision allowances independently:

```text
new ceiling = max(current ceiling, cumulative used + target remaining)
used stays unchanged
```

All accounting, allocation, revision spending and manual increases serialize under
the existing root storage lock. The renewal record, storage charge and goal update
commit together. Storage pressure or an expired final write rolls back the whole
top-up. Runtime grants permit renewal record insertion and inspection, not updates
or deletion. Migration `0019_standing_goals` must run through the operator path;
runtime startup rejects older schemas. Downgrades remain unsupported.

The explicitly renewed root ceiling replaces the initial root budget defaults
when admitting new standing root work. Accepted descendants retain their original
tighter allowance profiles. Renewal never changes their deadlines, terms, request
identities, disclosure grants, execution permission or concurrency reservations.
Declines/completion can release an outstanding place without refunding spent units.
Manual increases remain separate owner commands and never get reduced by renewal.
For standing goals they may explicitly raise the cumulative ceiling beyond the
initial default, while finite-goal profile caps remain in force.
Suspended and terminal goals receive no top-up; elapsed standing deadlines also
deny renewal. Clearing an allowance blocker permits reassessment and does not
clear other obstacles or restore revoked authority.

## Observation and task generation

Standing goals stay active when satisfaction passes. Trusted event/periodic
reassessment evaluates current satisfaction before proposing new work. Satisfied
or unknown status causes no new planning. New planning, preparation, fresh request
allocation and first provider claim require an unexpired completed trusted check
that reports unsatisfied, without a no-progress obstacle. Current pinned goal and
check definitions remain required. A later satisfaction check fences pending plan
steps. Existing accepted work and its stopping observations remain separate.

Evidence adapters must identify fresh observations in their facts and establish
original authority, freshness and permitted progress. Extending an expiry on an
unchanged fact is not a new observation. Missing, stale or erroneous evidence
cannot authorise new standing tasks. Production observation provenance and
retention belong to later tickets; these tests use explicit synthetic installed
adapters. Component verification does not establish integrated workload, sandbox,
soak or release qualification.
