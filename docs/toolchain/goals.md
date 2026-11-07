# Root goals and shared request units

Owners use the private `GoalClient` or `mycelial goal` commands to submit, list,
inspect, suspend, resume, cancel or increase a goal's request ceiling. Mutations
require `owner:goal:manage`; reads require `owner:records:read`, an enabled owner
relationship and a fresh authenticated proof. A goal type must be registered and
explicitly activated before submission. Submission pins the type/check references
and stores satisfaction as unknown; it does not run planning or a satisfaction check.

```text
owner submit → durable root goal + separate request/revision allowances
requester allocate → exact charged unit + outstanding reservation
provider claim online → durable claim (acceptance still unknown)
provider durable decision → independent acceptance observation
```

The initial profile permits 20 request units, five plan revisions, four outstanding
root requests and eight pursued goals. Explicit submission ceilings can be tighter.
An allocation binds the original goal, requester, provider, request and operation,
immutable capability, request fingerprint and original acceptance/input/completion
deadlines. The addressed provider must claim it at the configured root authority;
a sender-supplied allocation record is insufficient. Current identity, online
membership, goal/type authority and effective inherited limits are rechecked.
Missing network configuration or membership authority denies new issuance/claims.

`AllocationClient` uses the public allocation/claim endpoints and distinct
`peer:budget:allocate` / `peer:budget:claim` scopes with the exact peer audience.
No response chooses a trusted authority endpoint. A new request ID consumes a new
unit. Same-ID changed intent conflicts; identical lookup returns retained history.
Neither an allocation nor a claim grants execution or disclosure permission.

Issued units remain charged after declines, expiry or uncertain delivery. A known
provider decline releases only its outstanding reservation. An unclaimed elapsed
unit closes and releases its never-active reservation during subsequent admission.
A claimed unit with unknown acceptance retains capacity until reconciliation;
expiry is not evidence that work was never accepted. Provider acceptance observations
are supplied through the installed authenticated compatibility/runtime seam; owner
HTTP cannot create them. Ticket 13 owns the actual durable task admission adapter.

Only a recorded accepted parent belonging to the requesting provider can obtain an
`accepted_task` continuation unit while the root is suspended/achieved. The parent
and root deadlines and remaining shared allowance still constrain it. Fresh root
plan branches stop during suspension or terminal outcomes. Failure, cancellation,
expiry or security withdrawal also blocks continuation. Task stopping/reporting and
delegation execution belong to their later tickets; no workers start here.

When further requested work exhausts its allowance, the root authority commits a
`request_allowance_exhausted` blocker before denying issuance. This is a durable
owner notification in goal list/show and private diagnostics. Increasing the total
ceiling preserves cumulative usage, original deadlines, satisfaction, explicit
suspension and terminal outcomes. It cannot exceed the current owner limits profile.
Planning/revision spending and standing-goal renewal remain with their owning tickets.

## Operator upgrade

Stop the services, apply forward-only migration `0008_goals` using the migrator,
and explicitly apply `grant_runtime` before restarting matching network/agent
versions. Runtime roles cannot run DDL or grant themselves privileges. Goal/input
references stay in payload storage; only safe goal authority, counters, allocation
bindings and conservative capacity reservations are retained in control storage.
A missing goal input returns unavailable content rather than silently replacing it.
Downgrade is refused to preserve charged and uncertain evidence.

## Verification

`tests/test_goals.py` exercises the SDK transport boundary.
`tests/integration/test_goals_postgres.py` exercises real PostgreSQL, pinned
Keycloak, TLS, MFA/native owner CLI, exact claims, denial, concurrency, conservative
capacity, continuation scope and restart-safe retained accounting. Set
`MYCELIAL_GOAL_INTEGRATION=1` and `MYCELIAL_SERVICE_IMAGE` to the freshly built
compatibility image on Linux. Native CLI tests require a private unlocked Secret
Service session. Exact results and acceptance mapping are recorded with ticket 11
and its PR. This component evidence does not establish workload/release qualification.
