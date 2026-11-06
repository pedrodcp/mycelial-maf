# Live authority changes (ticket 07)

This component extends the private TLS service foundation. It does not enable
peer work/task routes, worker sessions, policies, task stopping or release gates.
The live PostgreSQL/Keycloak compatibility tests are opt-in Linux checks, distinct
from the reference 50-agent workload and soak measurements.

## Provisioning and compatibility

Apply forward-only migration `0004_authority` with the migrator, then explicitly
run `grant_runtime` with operator credentials. Runtime has no DML permission on
`identity_revocations` or `membership_publishers`; it cannot establish its own
publisher or erase compromise evidence. Configuration and keys remain private
external files, outside source and logs. Existing owner-only trust profiles remain
valid and cannot authenticate peer membership events.

For one issuer serving both roles, configure `audiences = ["owner-api", "peer-api"]`
and `peer_audience = "peer-api"`. Exactly one other audience is the management
resource. A separate peer-only issuer may contain only its explicit peer audience;
it grants no owner route access. JWTs must address exactly the selected resource;
combined owner/peer audience tokens, ambiguous selectors, and exchanged audiences
are denied. Network API profiles continue to select their single network audience.

Register the exact network-service principal in the agent's operator-controlled
registry, with its network binding and `network:membership:publish` scope. Call
`register_membership_publisher(engine, network_id, principal_id, agent_principal_id)` once.
The receiving full record must match the runtime's own agent/owner and this exact
operator-bound agent principal. It cannot disclose another member's private record.
Administrators, owners and admitted agents cannot substitute for this publisher.
The reserved control-origin route
`POST /v1/agents/{agentId}/events` currently accepts only this membership publisher;
other peer event types remain unavailable.

`DeliveryClient.publish_membership_event` sends an `EventSubmission` with sourceId
set to the configured network UUID, typeRef `{name: "membership.changed", version:
"1"}`, and an exact `MembershipRecord` payload. Keep the event ID and canonical
content unchanged for a retry; transport authentication uses a new DPoP proof.
Identical retries return the original receipt. Changed content conflicts. The
receipt reports durable processing of the hint, never business acceptance or
confirmed remote stopping. Processed hint metadata uses bounded control storage
and its safety reserve without taking an ordinary inbox slot. Retained raw
administrative event/result content uses payload storage and the separate safety
payload reserve; it is never copied into control-only backup data.

To enable the periodic network check, configure `network_origin`, exact trusted `network_issuer`,
`network_agent_profile` (the existing strict agent-profile JSON with private key
file references), and optionally `network_ca_file`. Profile agent/network IDs must
match the runtime. Directory advertisements never select this trust. The supplied
container fixture copies only these explicit keys and CA references into its
read-only private service mount.

## Enforcement and recovery

Administrator SDK/CLI operations `approve`, `suspend` and `remove` retain command
identity, expected revision and exact reason binding. Removed registrations cannot
reopen. Suspension/removal metadata uses the 4 MiB control reserve. Bounded private
administrative event/result content stays in the payload schema and uses its own
4 MiB reserve within the unchanged 256 MiB total (ordinary 252 MiB). Exhausting
either total denies the update without acknowledgement. Ordinary application
results still use the ordinary payload allowance.

Events retain the highest observed revision and can only hold authority. A fresh
online status response must bind the random query, network, exact agent IDs,
observation time, revision and state. Same-revision contradictory state fails
closed; older events cannot overwrite current facts. Only a consistent equal or
newer live response can clear a hint. Learned suspension facts commit even if
another member in the same batch is stale or conflicting. A contradictory
same-revision authenticated event or live response commits a persistent conflict
hold before rejecting the fact; equal-revision approval cannot clear it. A strictly
newer coherent live revision is required. No response or event changes a task,
goal, grant or deadline; reinstatement cannot revive them.

`LiveAuthority.verify(sender, recipient)` performs a new online exchange every
time. Network loss never uses a cached approval and retains owner-visible holds.
The coordinator closes SQL before remote I/O, then rechecks the exact observation
revisions, local clock, leadership and disk boundary under the storage lock before
committing an uncertain dispatch. Dispatch without a configured authority gate is
closed; the explicit `compatibility_only` switch exists solely for the ticket 06
delivery harness. Production installs no peer business transport in this ticket.

Active compatibility subjects persist separately from historical event subjects.
Verification activates its pair; the trusted owner of a closed collaboration calls
`deactivate`. Polling runs every five seconds with reserved control workers/database capacity,
including a separate own-status query that still works while suspended, then one active
batch of at most 50 per pass with a fair cursor. The component test qualifies the
10-second revision-observation bound for its active pair. Later task ownership
and load qualification must prove the bound for all supported active concurrency;
the batch size is not a network membership capacity limit. Historical event-only
subjects do not starve active polling or consume an unbounded scan.

Use `revoke_identity` with operator credentials to append an irreversible issuer
kid, registered client ID or proof thumbprint denial. Every authenticated call
checks this durable table, retains only its verified public trust tuple, and rechecks
it under the same storage lock used by operator revocation before a protected mutation.
Outbound permits bind the explicitly configured issuer/principal/client, actual
access-token signing kid, proof thumbprint and assertion-key thumbprint; the claim
rechecks each scoped denial without deriving trust from a token URL. These checks
also apply with a fresh cached issuer key and unexpired token.
Restart does not erase denials. Rotate to new keys explicitly under the owning
issuer/client operator authority; existing identity compatibility tests exercise
real issuer overlap, client/proof rotation and bounded unknown-key refresh.
Runtime also compares application/database clocks on each authority boundary;
clock divergence over five seconds denies fresh operations. Token leeway does not
extend business deadlines.

Owner-authenticated diagnostics expose bounded safe reason categories, including
membership state/authority loss and known identity compromise. Records and pending
or uncertain outbox rows remain intact. Suspension can race after a cross-host
status response or after a local dispatch claim. Local state records uncertainty;
it cannot recall disclosed data or prove that an unreachable remote process
stopped. Worker-safe stopping and task outcome reconciliation belong to later
execution tickets.

## Qualification commands

```sh
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/python tools/check.py
MYCELIAL_AUTHORITY_INTEGRATION=1 MYCELIAL_SERVICE_IMAGE=mycelial-service-compat:local .venv/bin/python -m pytest tests/integration/test_live_authority.py --tb=short --no-showlocals
```

The service workflow builds the same frozen image in three isolated matrix jobs
and runs the authority, delivery and service/directory suites once each in parallel. The identity
workflow separately runs real issuer/client/proof rotation. Only safe JUnit and
public build manifests are retained; fixture keys, tokens, passwords and profiles
are excluded. Individual acceptance slices are A12/A13/A61/A63; whole integrated
acceptance and workload/release qualification remain pending.


## Durable network event production

Every administrator lifecycle change atomically records an immutable
`membership_change_events` intent with its exact revision, even without publisher
credentials or a configured receiver. The only recipient is the affected agent;
full private membership records are never broadcast to other members. Other
participants use the minimal status API for their active checks.

Operators explicitly call `register_membership_receiver(engine, agent_id,
control_origin)` in the network database. The origin is a reviewed canonical HTTPS
control endpoint; no public-port arithmetic or caller-provided routing is used.
Set the network service's `membership_publisher_profile` to a protected JSON file
containing version 1, networkId, principalId, issuer, clientId, tokenEndpoint,
assertionKeyFile, proofKeyFile and optional caFile. This identity must equal the
stored network-service principal and have only its registered publisher scopes.
Keys use the existing private regular-file checks. Omit the profile to retain
pending events until explicit provisioning.

The publisher drains one due event per bounded poll, claims a ten-second lease,
marks the send uncertain before remote I/O, and settles only its exact live claim
and validated original receipt. Missing endpoints remain pending; unavailable
receivers, lost replies, compromise or issuer outages preserve pending/uncertain
state for idempotent retry. Issuer signing kid and client-assertion thumbprint are
distinct denial scopes. The actual compatibility test runs this configured
publisher against real issuer tokens, private database roles and the receiving
TLS control route using the event produced by the administrator transaction.


Migration `0004_authority` also moves legacy arbitrary administrator reason text
from membership control JSON into `payload.membership_reasons` in batches of 100.
Authorized typed membership responses rejoin the exact retained reason; minimal
status responses disclose no reason or owner/principal data. New control event rows
retain only references, digests and delivery lifecycle; raw event/result bodies
remain in payload tables. Control-only backups must exclude the entire payload
schema, including these administrative bodies.

The upgrade recalculates canonical control and reason payload bytes in the same
operator transaction. Existing data must fit the unchanged 256 MiB payload total.
Insufficient payload headroom or invalid legacy shape aborts and rolls back the
whole upgrade, including copied records and the schema version. Operators must
restore payload headroom through the approved retention/repair procedure before
retrying; migration never deletes live content, borrows control accounting for
raw data, or expands the quota. Existing ordinary payload beyond the new 252 MiB
admission ceiling remains retained; only new ordinary payload growth is blocked.
Non-growing bookkeeping/cleanup remains valid within the overall dimension caps.


Restart qualification waits on observed control readiness, never a fixed sleep.
An unrevoked owner must obtain the exact addressed authenticated diagnostics and
retained revocation marker before the compromised publisher is tested again.
Transient availability is retried only within the fixture's existing bounded
startup window; 401/403, malformed diagnostics, wrong bindings, missing security
facts and the publisher's strict denial assertion are not treated as readiness.
The compatibility case repeats this sequence for three process restarts.


Each service matrix job retains the same real disk-headroom preparation, pinned
service/issuer image, native DBus credentials and unchanged timeout/security
thresholds. Evidence artifacts are named `service-foundation-authority-evidence`,
`service-foundation-delivery-evidence` and `service-foundation-services-evidence`;
each contains its safe JUnit plus public manifests. The concurrency key includes
workflow, head repository and head branch, so push/PR events for the same branch
replace duplicate runs without mixing unrelated forks or workflows.
