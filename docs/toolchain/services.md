# Private service foundation

Ticket: [04 — Start isolated, authenticated services](../../.scratch/framework-implementation/issues/04-isolated-authenticated-services.md).
Authority: [approved implementation/operations profile](../../.scratch/framework/implementation-and-operations.md)
and [v1 contracts](../contracts/v1/README.md).

## Implemented surfaces

`mycelial serve --config service.toml` runs exactly one agent or network instance
per process. Public and control HTTPS listeners share bounded ingress accounting
but reserve separate accepted-socket/TLS capacity before accepting connections.
For an agent, the split is 28 public plus 4 control connections; for the network,
120 plus 8. Ordinary traffic cannot take the reserved control sockets. One source
address can hold at most three quarters of a listener's connections (21 and 3 for
an agent, 90 and 6 for the network); the listener closes more of them at once.
Callers behind one proxy or NAT share one address. Many addresses together can
still fill a listener, so limit who can reach it at the network level.

The control listener implements
`GET /v1/owner/agents/{agentId}/diagnostics`, requiring a registered owner human
or owner service, `owner:records:read`, the configured audience, fresh DPoP and
the stored owner/agent relationship. Token claims cannot register identities or
select a foreign database. Unknown and foreign agents return the same safe 404.
The exact `DiagnosticsRecord` contains only agent/build/schema/profile/state,
fixed fault categories and observation time.

`/health/live` and `/health/ready` are local-only, coarse probes. Forwarded headers
are not trusted. The [network enrollment/directory guide](directory.md) documents its authenticated
business routes. Unimplemented routes return 404; the CLI keeps their commands unavailable.
`restricted_linux` deliberately fails readiness until restricted workers land.

## Operator configuration

Install the frozen package as described in the [toolchain guide](README.md).
Configuration is strict TOML, version 1, with no inline passwords or executable
hooks. This synthetic agent example shows every required field:

```toml
version = 1
kind = "agent"
instance_id = "00000000-0000-4000-8000-000000000402"
owner_id = "00000000-0000-4000-8000-000000000401"
network_id = "00000000-0000-4000-8000-000000000400"
public_origin = "https://agent.example.test:8443/"
control_origin = "https://agent.example.test:8444/"
listen_host = "127.0.0.1"
listen_port = 8443
control_port = 8444
profile = "trusted_process"
tls_certificate = "/run/mycelial/service.crt"
tls_private_key = "/run/mycelial/service.key"

[database]
host = "db.example.test"
port = 5432
name = "agent_example"
role = "agent_example_runtime"
password_file = "/run/mycelial/runtime.password"
ca_file = "/run/mycelial/database-ca.crt"

[[trusts]]
issuer = "https://identity.example.test/realms/mycelial"
jwks_uri = "https://identity.example.test/realms/mycelial/protocol/openid-connect/certs"
audiences = ["owner-api"]
ca_file = "/run/mycelial/identity-ca.crt"
```

Use canonical HTTPS origins ending in `/`, distinct listener ports and exactly
one audience per trusted issuer (one to four distinct issuers). The certificate
must cover the configured names. The default bind is loopback; explicit
`0.0.0.0` binding remains TLS-only. For a network configuration, omit `owner_id`,
set `kind = "network"`, and make `instance_id` equal `network_id`.

Passwords and service private keys must be regular, nonsymlink files owned by
the service UID, mode 0400 or 0600. Secret reads are bounded to 16 KiB. Mount only
the instance's runtime password/key and public trust files into its container.
Keep operator and migrator credentials outside service mounts. Startup checks
the TLS pair, schema revision, database durability/privileges, exact instance
binding, stored authority and trusted issuer keys before opening listeners.

### Revocation capture

Set `recovery_authority_journal_profile` to an absolute protected profile path
to capture agent membership observations and policy or limits revisions.
In the custodian registry, give the runtime producer the `revocation` scope and
the `membership_observations` and `policy_activations` revocation families.
Use the existing operator producer for identity revocation.
Keep the runtime profile and its registered producer binding after enrollment.

The agent requires signed publication before it returns a covered receipt or
uses newly observed authority. During a custody failure, a mandatory denial
can commit locally and return `journal_capture_pending`. The affected authority
stays blocked when the source cannot prove prior intent.
Capture does not enable work in a restored database.

### Accounting capture

Set `recovery_accounting_journal_profile` to an absolute protected profile path.
Grant the registered producer the `accounting` scope in independent custody.
Retain the existing `recovery_journal_profile` for allocation and worker evidence.
Use the same registered stream and producer for captured allocation limit changes.
Keep the accounting profile and source binding after enrollment.

The service requires signed publication before it acknowledges covered changes
or uses the new accounting state. During custody loss, mandatory denials take
effect and unresolved reservations stay held. Restore stays in quarantine.

Live control admission counts both retained business records and DPoP replay
records in `control.storage_usage.control_bytes`. The `proof_replay_bytes`
column measures replay rows until expiry cleanup deletes them. Proof consumption
and cleanup update both counters in the same transaction. Signed business
quota uses the live total minus the replay measurement. The service can record
fresh proofs for stop requests during custody loss within its safety reserve.

Migration `0075_proof_replay_quota` derives the replay measurement from existing
rows and preserves the live total. It refuses inconsistent totals. Control
archives report the combined control total in `storage_usage` and use the
existing bounded replay view. The new measurement stays in source storage.

### Child-task capture

Child-task capture is active for every agent that sets
`recovery_journal_profile`. It uses that profile. There is no separate setting.
In the custodian registry, give the producer of that profile the `child` scope.
Without it, child changes fail closed with `journal_forbidden`. Child records
use the `child` scope only. The approval consumption of an approved dispatch
claim is recorded once, in the ticket 45 action capsule
(`recovery_action_journal_profile`), not in the child record.
Keep the profile and its source binding after enrollment. Capture stays active
after enrollment or after a gap, even if you remove the profile setting.

Capture covers these owners:

- Requester attempts: start, retry, preparation, parent-child binding, the
  dispatch claim and the observed provider decision.
- Provider decisions: declines, expiry and withdrawal.
- Root goal-work controls and root child observations.
- Delegation stop intent and observed child state.
- Task cancellation intent and settlement, including `childrenStopState`.

Each change reserves a signed intent before the owning SQL runs. The owning
transaction commits the change and an immutable relay. The service publishes
the signed terminal before it acknowledges the change or uses it again. A
timeout or a missing decision stays `uncertain` and does not refund an attempt.
Records hold only typed IDs, revisions, digests, closed states and UTC clocks.
Message bodies, contracts, credentials and free-text explanations stay in
their owners.

Mandatory restrictions still commit during custody loss. These are withdrawal,
expiry, provider declines, cancellation intent, stop intent, `never_accepted`
and goal close. Each one leaves a durable gap. The affected row stays denied
with `journal_capture_pending`. A parent stays `childrenStopState=unconfirmed`
until the child observation is published.

One check covers at most 1,024 child attempts; a larger set stays `unconfirmed`.
The service remembers relays that it verified, in memory only, so it does not
repeat their signature checks while it holds the parent task lock. It still reads
the rows and the profile again under the lock. After a restart, the first check
of each parent can take longer.

Gaps are sticky in this release. Nothing clears a gap until ticket 49 builds
reconciliation, and the runtime role has no `DELETE` on the gap table, so do not
delete gaps by hand. A gap keeps only its own row denied. Gaps count against
`MAX_GAPS`, not against `MAX_PENDING_RELAYS`, so they never block ordinary work
on other rows. After a custody outage:

1. Keep the custodian available, or restore it.
2. The background poll then publishes the pending relays, and ordinary work
   resumes.
3. Rows with a gap stay denied until reconciliation (ticket 49).

A peer can create a gap on a row this agent has never seen: it withdraws an
unknown request while custody is down. Each requester may hold at most
`MAX_REQUESTER_GAPS` such gaps, and all gaps together are bounded by `MAX_GAPS`.
Over either bound the withdrawal is refused with the retryable
`journal_capacity_exceeded` (429) before anything is written. The requester
retries once custody is back, when no gap is needed. Mandatory changes of an
existing request or task are never refused. They commit and record their gap
even past `MAX_GAPS`, so that bound only stops gaps on unknown rows.

If the requester cannot publish the N1 dispatch claim after the claim commits,
it never sends the request, and later retries do not send it either. The
attempt is spent and stays `uncertain`, although nothing was sent. This fails
closed. Ticket 48 owns resuming a claimed but unsent request.

Migration `0079_child_changes` (after `0078_action_lifecycle`) adds `control.recovery_child_changes`,
`control.recovery_child_changes_enrollment` and `control.recovery_child_gaps`.
A trigger pins each relay to the enrolled role and transaction. It allows one
terminal update and forbids deletion. The runtime role gets `SELECT` and
`INSERT` on the three tables and `UPDATE(terminal_receipt)` on the relay table.
A gap row records `requester_id` only for a gap on an unknown row.
Startup checks these grants. Control archives use table set `control-v79`.

Limits:

- `MAX_PENDING_RELAYS` (4,096) bounds unpublished relays for ordinary changes.
  Published relays and gaps do not count. Storage charging bounds published
  relays. A mandatory change is never refused at this bound.
- `MAX_GAPS` (4,096) bounds all gaps for gaps on unknown rows.
  `MAX_REQUESTER_GAPS` (64) bounds one requester's gaps on unknown rows.
- `MAX_HISTORY_SUBJECTS` (1,024) and `MAX_HISTORY_RELAYS` (4,096) bound a
  dependent history scan. A larger scan is denied. It is never truncated.
- Background publication handles 16 relays per batch.

A provider-decision subject is a UUIDv5 over the (requester, request) pair. One
peer cannot block another requester's decisions by reusing its request ID.

Installed fixtures size custody at 64 MiB for producers with several scopes.
Each open removal-plan intent reserves about 1.06 MiB (`MAX_FRAME` + 64 KiB).

Capture is producer evidence only. Restored work stays quarantined, and
`coverageScopes` stays empty.

### Session capture

Session capture (ticket 47) uses `recovery_journal_profile` and the provider
work enrollment. There is no separate setting or enrollment table. Capture is
active when the profile is set, the work enrollment exists or a session gap
exists. An installed agent with the profile enrolls at startup. In the
custodian registry, give the producer of that profile the `session` scope, and
also `accounting`, `child` and `deletion`. Without them, the session changes
that need those scopes fail closed with `journal_forbidden`.

Each session change has a fixed scope set:

| Change | Scopes |
| --- | --- |
| Checkpoint continuation (K1) | `accounting`, `session` |
| Channel replacement on a continued job (W1) | `session` |
| Checkpoint creation on a continued job (W2) | `accounting`, `deletion`, `session` |
| Finish, return or reconciled stop of a continued job (W3–W5) | `accounting`, `child`, `session` |
| Interruption and session revocation (I1–I3) | `child`, `session` |
| Decision jobs (D1–D4) | `session` |

Each change reserves a signed intent before the owning SQL runs. The owning
transaction commits the change and an immutable relay. The service publishes
the signed terminal before it acknowledges the change, returns a channel or
starts a process. Records hold only typed IDs, generations, revisions,
digests, closed states and UTC clocks. Session tokens and their verifiers,
task input, checkpoint bytes, worker output, worker instance strings (kept
only as a digest), handler bodies, credentials and free-text reasons stay in
their owners.

Every change names the root of its stable job: the first launch, the
checkpoint continuation or the decision-job preparation. It also names its
parent, the latest published record of that job. The custodian checks that
both are committed terminals of the same producer and the same job. A
continuation must also name the previous job's committed stop and the
checkpoint's committed creation.

Interruption, session revocation and a decision close without stop evidence
still commit during custody loss. Each one leaves a durable gap, and the job
stays denied with `journal_capture_pending`. None of them releases running or
return capacity, frees a decision slot or confirms cancellation. Only an
installed supervisor stop observation does. Session expiry, a coordinator
fence or a withdrawal is a denial and never proves that a worker stopped.

Gaps are sticky until ticket 49. The runtime role has no `UPDATE` or `DELETE`
on the gap table, so do not delete gaps by hand. Every mandatory session
change applies to an existing job row, so gaps are bounded by those rows.
`MAX_PENDING_RELAYS` (4,096) bounds unpublished relays for ordinary changes
only. `MAX_HISTORY_SUBJECTS` (1,024) and `MAX_HISTORY_RELAYS` (4,096) bound a
dependent history scan. A larger scan is denied, never truncated. Background
publication handles 16 relays per batch and up to 16 batches per poll. Each
batch starts after the last relay of the previous one, so relays that keep
failing don't block later relays.

A decision close without stop evidence (D3), including a D2 close that lost
custody, keeps its decision slot occupied while its gap exists. Only a
reconciled close with launcher evidence (D4) frees the slot, and D4 is refused
while the gap exists, so the slot stays held until ticket 49 reconciles the
gap. There are at most two decision slots, so two such gaps make every new
decision fail with `busy` (429). Restoring custody doesn't clear the gaps. If
decisions keep failing with `busy` after a custody outage, check
`control.recovery_session_gaps` for `decision_jobs` rows.

Migration `0080_session_changes` (after `0079_child_changes`) adds
`control.recovery_session_changes` and `control.recovery_session_gaps`. A
trigger pins each relay to the inserting transaction and to the work
enrollment's profile. It allows one terminal update and forbids deletion. The
runtime role gets `SELECT` and `INSERT` on both tables and
`UPDATE(terminal_receipt)` on the relay table. Startup checks these grants.

The migration also drops the three `worker_jobs(job_id)` foreign keys of the
ticket 31 launch, session and stop relays. A checkpoint continuation replaces
the task's job in place, and those keys refused that once a captured first job
existed. Triggers keep the same guarantees:

- A relay can name only the current job of its task.
- A job row named by a relay or session change can't be deleted, and
  `worker_jobs` can't be truncated.
- A job ID changes only after the old row is archived, identical, in
  `worker_history` with a `stopped` job and a `revoked` session.
- `worker_history` is append-only. A row can't be updated or deleted, and the
  table can't be truncated, because the old relays then name only the archive.

Control archives use table set `control-v80`.

Retained checkpoints follow these rules:

- Expiry only denies. A continuation of a checkpoint past its `delete_by`,
  including a bound that a shorter retention policy set, or past an inherited
  source bound fails with `checkpoint_unavailable`. Expiry never consumes,
  deletes or releases anything, and it needs no custody.
- The removal record of a checkpoint that a continuation consumed names that
  continuation's committed record. The custodian and restore reader refuse a
  removal that hides a continuation, and a continuation committed after its
  checkpoint's removal.
- The removal of a checkpoint saved by a continued job is published like a
  first checkpoint's removal. It must match that job's signed creation record
  exactly: agent, checkpoint, job, state digest, original `delete_by` and the
  reclaimed bytes. A saved state without those details never matches, so its
  removal stays pending.
- A shorter retention policy reaches a restore through its published retention
  floor, and a quarantine through its own record. Until that floor is published,
  the source refuses to continue the checkpoint. See
  [recovery](../recovery.md) for both records (ticket 61).
- Checkpoint, job history, recovery decision and worker evidence metadata is
  never deleted. The runtime role has no `DELETE` on those tables. Cleanup
  removes only the saved checkpoint bytes.

Session capture is producer evidence only. The `session` scope stays
uncovered, restored work stays quarantined and `coverageScopes` stays empty.

#### Custody outage during a restart sweep

Each runtime poll first sweeps the active job sessions of other runtime
holders, for example after a restart. Each revoked channel is a mandatory
interruption (I2). The sweep handles at most 16 jobs per transaction and 16
transactions per poll, so larger backlogs finish on later polls. Each custody
call during the sweep has a 0.75-second deadline, which bounds how long a
transaction holds the storage and coordinator locks.

The sweep runs only while the runtime holds a live coordinator lease. With
capture enrolled, a runtime gets that lease only by publishing it through
custody. This stops two runtimes from writing at the same time. So the result
of a custody outage depends on when it starts:

- **Custody goes down after the runtime has its lease.** The sweep still runs.
  The channels are revoked, the tasks show `recovering` with execution
  `unknown`, and each job gets a gap. Running and return capacity stay held.
  Reconciling the stopped worker, continuing a checkpoint and settling
  cancellation of those jobs are denied with `journal_capture_pending`. This is
  accepted until ticket 49 closes gaps.
- **A runtime starts while custody is down.** It reports ready but cannot get
  its lease, so it sweeps nothing. The stale channels stay active, and their
  capacity stays held, until custody returns and a later poll sweeps them.
  Every use of a stale channel is still checked by the session expiry and
  coordinator fence guards.

Neither case turns an unknown execution into a known stop.

To limit the impact:

1. Check the custodian before you restart an agent runtime. A runtime started
   with custody down does not sweep, and a sweep that loses custody turns each
   stale channel into a gap.
2. List the affected jobs with
   `SELECT subject, first_change_id FROM control.recovery_session_gaps WHERE family = 'worker_jobs';`.
3. Don't delete gaps, edit `worker_jobs` or change `work_capacity` by hand.
   The held capacity is the safe state.
4. If held capacity blocks new work, record the job IDs and wait for the
   ticket 49 reconciliation. Restoring custody publishes pending relays, but
   it doesn't clear a gap.

### Delivery capture

Delivery capture (ticket 48) uses `recovery_journal_profile` and pins its own
enrollment, `control.recovery_delivery_enrollment`, because owner events reach
agents that have no work profile. Capture is active on an agent when the
profile is set, the enrollment exists or a delivery gap exists, so removing
the setting never re-opens fresh authority. An installed agent with the
profile enrolls at startup. Network services never capture deliveries. In the
custodian registry, give the producer of that profile the `delivery` and
`accounting` scopes. Without them, every receipt, processing and outbox change
fails closed with `journal_forbidden`. Test and fixture harnesses that run a
journal-profile agent which receives messages or events, or runs the
coordinator, must register both scopes too.

Each delivery change has a fixed scope set:

| Change | Rule | Scopes |
| --- | --- | --- |
| Event receipt (V1), message receipt (V2) | ordinary | `accounting`, `delivery` |
| Requester stop receipt, `work.withdraw` or `task.cancel` (V3) | mandatory | `delivery` |
| Inbox processing (P1), event ingest (P2) | ordinary | `accounting`, `delivery` |
| Event expiry (P3) | mandatory | `accounting`, `delivery` |
| Outbox enqueue (D1), send record (D3) | ordinary | `accounting`, `delivery` |
| Send claim (D2) | ordinary | `delivery` |
| Legacy row adoption (X1) | ordinary | `accounting`, `delivery` |

Each change reserves a signed intent before the owning SQL runs. The owning
transaction commits the change and an immutable relay. The service publishes
the signed terminal before it acknowledges the change (the returned receipt,
a 202 response, a transport call) or before dependent fresh use: processing,
dispatch, a retry, a deduplicated return, a woken goal evaluation or the reuse
of a released queue slot. Records hold only typed IDs, receipt sequences,
generations, digests, closed states, queue deltas and the original UTC clocks.
Message and event bodies, payload references, `statusPath`, credentials, DPoP
proofs and free-text reasons stay in their owners. Publisher-chosen event
source, event and type identifiers are kept only as SHA-256 digests.

A missing receipt never proves non-delivery. No path turns a lost reply, a
timeout, an invalid response, an empty `{}` stop receipt, a gap or a removed
payload into "not delivered", "not processed" or a refund. Only a validated
recipient receipt moves an outbox intent to `recorded`, and only an owning
local commit moves an inbox receipt to `processed`.

During a custody outage:

- Ordinary changes are refused with `journal_unavailable` or
  `journal_capture_pending` (503). Nothing is written: no inbox row, no queue
  slot and no receipt sequence for a new receipt, and a pending event or
  outbox intent stays pending and keeps its slot. Retry after custody returns;
  an exact retry reuses its reserved intent.
- A stop receipt (V3) still commits, with a sticky gap. Under the known
  ticket 48 risk the stop returns `{}` instead of a receipt, and the
  requester's stop reconciliation retries until custody returns. A redelivery
  of a gapped stop stays denied until ticket 49. Gaps of stops for an unknown
  subject (no inbox row, request or task) are bounded: 64 per principal and
  4,096 in all, refused with `journal_capacity_exceeded` (429).
- An expired event (P3) still commits, with a sticky gap, and its inbox slot
  stays held until ticket 49 reconciles the gap. Retention cleanup still
  removes the expired payload.

Gaps are sticky until ticket 49. The runtime role has no `UPDATE` or `DELETE`
on the gap table, so do not delete gaps by hand. If a publisher's inbox stays
full after an outage, check
`SELECT family, row_id, first_change_id FROM control.recovery_delivery_gaps;`
and record the rows for the ticket 49 reconciliation.

Dependent use is fail-closed and ordered:

- The coordinator publishes its own pending relays before each claim or send.
  If one cannot be published, processing and dispatch stop until it can.
- Processing never skips the oldest pending inbox row. If that row's receipt
  terminal is unpublished, or the row is gapped, the whole queue waits.
  Event ingest also waits behind an oldest event that is an unadopted legacy
  row whose facts don't fit the closed types.
- A new inbox reservation is refused with `journal_capture_pending` while the
  same publisher has an unpublished slot release. The publication poll clears
  this within seconds once custody is available.
- A storage change that stopped before its SQL commit leaves an open reservation
  in custody. The next storage change of the same service closes it, as a change
  of nothing, and continues. An open retention refund is not closed: its job
  tries again until it is complete. Update the custodian before the service: an
  older custodian refuses the new read, and the change then waits for an exact
  retry, as before.
- A goal evaluation woken by an event is used only after that event's ingest
  terminal is published. The check and the use hold the storage lock and the
  evaluation's row lock together, and event ingest never links an event to an
  evaluation that has already left `pending`.

A blocked oldest event is not skipped, and it does not block forever. An
unpublished terminal clears once custody publishes it, and a fit legacy row
clears once adoption adopts it. A gapped row or an unfit legacy row never
clears that way: the queue waits until that event's first bound elapses: its
`history_delete_by`
(the earliest of the receipt time plus `history_retention_seconds`, 30 days by
default, the operator's history bound, the publisher's `expiresAt` and the
ticket 41 first-bound deadline), or the removal of its payload by retention
cleanup. Ingest then expires it (P3) and moves on to the next event. If its
proof is still missing, the expiry commits with a sticky gap and its inbox
slot stays held until ticket 49. In the worst case, one event the service
can't route blocks event ingest for every publisher for the full history
retention, and pending events behind it keep their inbox slots. As an
operator, find the blocking row with:

```sql
SELECT i.receipt_id,
       i.sequence,
       i.receipt->>'receivedAt' AS received_at,
       i.history_delete_by,
       (SELECT count(*) FROM control.recovery_delivery_changes c
         WHERE c.family = 'inbox' AND c.row_id = i.receipt_id) AS relays,
       (SELECT count(*) FROM control.recovery_delivery_changes c
         WHERE c.family = 'inbox' AND c.row_id = i.receipt_id
           AND c.terminal_receipt IS NULL) AS unpublished_relays,
       EXISTS (SELECT 1 FROM control.recovery_delivery_gaps g
         WHERE g.family = 'inbox' AND g.row_id = i.receipt_id) AS gapped
FROM control.inbox i
WHERE i.channel = 'event' AND i.state = 'pending'
ORDER BY i.sequence
LIMIT 1;
```

`relays = 0` means a legacy row that adoption has not adopted (or skipped as
unfit). `unpublished_relays > 0` means custody has not yet published its
terminal. `gapped` means the proof is missing until ticket 49. A null
`history_delete_by` (a row older than migration 0025) falls back to
`received_at` plus `history_retention_seconds`. Do not edit or delete the row;
wait for custody or for the bound, and record the row for ticket 49.

The background poll publishes pending relays (16 per batch, up to 16 batches
per poll) and adopts legacy inbox and outbox rows that predate capture (16
rows per transaction, 16 transactions per poll, split evenly between the
inbox and the outbox). Each family keeps its own scan position, which moves
past every row the poll visited and starts again at the beginning after the
last row. A legacy row whose facts don't fit the closed types is skipped and
stays denied, but it never stops later rows from being adopted. An unadopted
legacy row is denied for dependent use until it is adopted.
`MAX_PENDING_RELAYS` (4,096) bounds unpublished relays for ordinary changes
only.

Each delivery capsule names the ticket 44 storage change that its transaction
commits when accounting capture is enrolled. Every relay charges storage, so
this includes the send claim (D2), the send record (D3) and the event expiry
(P3).

Each delivery relay charges 32 KiB (`RELAY_BYTES`) of control storage. It is
immutable, and only [relay reclaim](#relay-reclaim) can delete it and refund its
bytes, after its row closes or a later relay replaces it. The ticket 44, 46 and
47 relay families also charge 32 KiB each, and nothing deletes those yet. Ordinary charges stop at 124 MiB
(`CONTROL_LIMIT`), which is about 3,968 relays in all, shared with every
other control record. With accounting enrolled, each delivery transaction
also commits a 32 KiB ticket 44 relay. Rough budgets before reclaim, if delivery
used all of control storage:

| Work | Relays per item | Items with accounting | Items without accounting |
| --- | --- | --- | --- |
| Owner or peer event (V1 receipt, P2 ingest) | 2 delivery + 2 accounting | about 990 | about 1,980 |
| Outbox send (D1 enqueue, D2 claim, D3 record) | 3 delivery + up to 3 accounting | about 660 | about 1,320 |

When control storage is full, ordinary delivery changes are refused with
`rate_limited` (429) and nothing is written: new receipts, processing,
event ingest, enqueue, send claims and send records. A send that was claimed
and sent but can't be recorded stays `uncertain`; it is never treated as not
delivered and never resent. Mandatory stop receipts (V3) and event expiries
(P3) may use the last 4 MiB safety reserve (about 128 more relays). Past that
they still commit, with a sticky gap. Monitor `control_bytes` in
`control.storage_usage`.

Relay reclaim (below) frees the storage of these relays after the custodian
confirms them. Without a custodian nothing is freed: past `CONTROL_LIMIT`,
ordinary changes are refused with `rate_limited` (429) for every principal, the
owner included. So watch `control_bytes`, and repair a custody outage soon. The
hostile-input, 50-agent and two-hour qualifications (tickets 37, 38 and 39) have
not run yet.

The coordinator's processing and dispatch seam (`process_one`,
`dispatch_one`) is captured at its owner, but the production server loop
installs no handler or transport. Today only tests and fixtures drive it. A
claimed but unsent requester `work.request` is never resent automatically
(decision 18): its attempt stays spent and `uncertain`.

Migration `0081_delivery_changes` (after `0080_session_changes`) adds
`control.recovery_delivery_enrollment`, `control.recovery_delivery_changes` and
`control.recovery_delivery_gaps`. A trigger pins each relay to the inserting
transaction, the enrollment's profile and its owning row. It allows one
terminal update and forbids deletion, except by the reclaim role since schema 83. Gaps and the enrollment are immutable,
and every new table refuses `TRUNCATE`. The runtime role gets `SELECT` and
`INSERT` on the three tables and `UPDATE(terminal_receipt)` on the relay
table. Startup refuses a runtime role that holds `DELETE` or `TRUNCATE` on
them, a table-level `UPDATE` on any of them, or a column-level `UPDATE` on any
column other than the relay's `terminal_receipt`. The check reads every column
from `pg_attribute`, so a column added later is covered too. The triggers
still refuse such updates if a role is mis-granted after startup. Control
archives use table set `control-v81`.

Delivery capture is producer evidence only. The restore projection keeps the
receipts, the uncertain sends and the queue places of these records. It sends
and processes nothing. The `delivery` scope stays uncovered, restored work
stays quarantined and `coverageScopes` stays empty.

### Relay reclaim

Relay reclaim (issue 62) deletes a published capture relay after the custodian
returns its exact terminal, and refunds only the bytes that the relay charged.
A service with `recovery_accounting_journal_profile`, or an agent with
`recovery_journal_profile`, polls once per second. A kind without its own rule
below is refused.

- One `SECURITY DEFINER` function, `control.reclaim_relays`, is the only delete
  path. Its owner is the `NOLOGIN` role `<database>_relay_reclaim`. For a
  database name over 49 characters, the role is `relay_reclaim_` and 32 hex
  digits of the name's SHA-256. The runtime role can only execute the function.
  Startup refuses any wider grant.
- `control.reclaim_relay_rows` is the per-kind step. Migration
  `0082_relay_reclaim` refuses every kind there. A family's own migration adds
  its static statement and its `DELETE` grant together with its tests.
- **Delivery relays** (migration `0083_delivery_reclaim`): a relay with a later
  one for the same row may go. The latest relay stays while its row is open. An
  inbox receipt closes at `processed` and an outbox intent at `recorded`; then
  one tombstone replaces all its relays. A row with a gap or an unpublished
  relay keeps every relay. A repeated message still gets its first receipt, and
  no change can follow a tombstone.
- **Accounting relays** (migrations `0085_accounting_reclaim` and
  `0087_goal_reclaim`): storage and publisher totals, work capacity, goals and
  allocation limits. A published relay with a later published one for the same
  subject may go. A goal goes from its oldest relay up, so a guard never sees half
  of a pair. The latest relay stays, except for a finished goal without a held
  step: one signed 2 KiB tombstone replaces its last relay (migration
  `0102_goal_markers`), and the database then refuses another end for that goal.
  A relay stays while an action change or an open retention refund names it, or
  while its total has a gap or an earlier unpublished relay. Fewer than 32
  such relays (1 MiB) wait, because each reclaim adds one relay of its own and
  can make a concurrent request try again. A reader that
  needs a deleted relay reads the exact committed change from the custodian, and
  is refused when the custodian doesn't answer.
- **Child-task relays** (migration `0088_child_reclaim`): cancellation, delegation
  and child-goal changes. A published relay with a later published one for the
  same row may go. The latest relay of a row stays while the row is open, and so
  does the latest delegation relay of an attempt, which holds the provider revision. A row with a
  gap keeps every relay, and fewer than 32 such relays wait.
- **Action relays** (migration `0089_action_reclaim`): approvals, configuration
  claims, disclosures and work attempts. A published relay with a later published
  one for the same subject may go, unless its owning row names it. The latest
  relay stays while the item is open. Broker action relays are never deleted.
- **Session relays** (migration `0090_session_reclaim`): worker jobs and decision
  jobs. The first relay (the root) and the latest one stay. A published relay
  between them may go. When a decision job stopped and freed its slot, one signed
  2 KiB tombstone replaces all its relays (migration `0101_session_markers`). It
  keeps the close and the hash of the job state, and the database then refuses
  each change of that job row.
- **Worker channel generations** (migration `0091_worker_session_reclaim`): the
  oldest published generations of a job may go. The latest one stays, and so does
  each one from the first that a checkpoint names, until the job is finished.
- **Authority relays** (migration `0092_authority_reclaim`): membership
  observations, policy and limits. A published relay that gives authority may go
  when a later published one exists and its owning row has moved on without a gap
  or a hold. A relay that blocks or revokes is never deleted, and the latest
  relay always stays.
- **Coordinator fence relays** (migration `0092_authority_reclaim`): a published
  generation below the current one may go when a later published one exists.
- **Membership relays of a network** (migration `0093_membership_reclaim`): a
  published approval may go when a later published change of that member exists.
  A suspension, a removal and the latest relay always stay. A late retry of an
  old approval asks the custodian for its proof.
- **Allocation relays** (migration `0094_allocation_reclaim`): an allocation has
  ended when it holds no capacity and accepts no more work, and every relay of it
  is published. Then one signed 2 KiB tombstone replaces its issuance relay, and
  its claim, closure, task and observation relays go after that. An exact retry
  still gets its first answer from the retained record.
- **Broker action relays** (migration `0095_action_claim_reclaim`): when the claim
  and the observation of an action are both published, one signed 2 KiB tombstone
  replaces the observation, and the claim goes after that. The tombstone keeps
  the adapter, parameter and receipt hashes, so later evidence for an unknown
  effect still binds to the first send. The claim itself stays spent.
- **Consent relays** (migration `0096_consent_reclaim`): a published grant goes
  after a later published change of the same content replaced it. A withdrawal
  and the latest change always stay. A late retry of a deleted grant gets
  `conflict`.
- **Collection relays** (migration `0097_content_reclaim`): original, derived,
  task-derived, uploaded and received content, and each file copy. A relay goes
  only after the removal of its content is published, because later content and
  the retention rules read its first plan. No tombstone is needed: the control row
  of the content stays, and each retry then gets `content_expired` or a conflict.
  A file relay also paid for the removal proofs, so 12 KiB of it stays charged.
- **Finished worker jobs** (migration `0098_finished_job_reclaim`): a first job is
  finished when it stopped, its task is closed, each relay of it is published and
  each checkpoint of it has a published removal. Then one signed 2 KiB tombstone
  replaces its stop relay, and its launch, channel and checkpoint relays go after
  that. The database then refuses each change of that job row. The removal and
  quarantine proofs of a checkpoint are never deleted. A continued job keeps its
  session relays.
- **Work acceptance relays** (migration `0099_acceptance_reclaim`): when an
  accepted task is closed, one signed 2 KiB tombstone replaces its acceptance. The
  tombstone keeps the hashes of the decision, request, terms and spent approval,
  so each later read still compares them.
- **Closed items** (migration `0100_closed_item_markers`): when an action or child
  item is closed, one signed 2 KiB tombstone replaces its last relay. Closed means
  a spent approval, a configuration claim, a claimed approved disclosure, a
  settled send, a decided attempt, a settled task or child, or a request decision
  that is final. The tombstone keeps the state hash of an action item. For a child
  it keeps the parent task, the stop state and the provider revision. A denied or
  revoked action item is not in this list: its last relay always stays. A late
  change of a closed item is still captured.
- A relay that another agent causes also counts against that agent's 4 MiB limit
  until the relay is deleted: a receipt of its message, the acceptance of its
  request, and the content that it sends. The later processing of a receipt
  charges only this agent. Otherwise an agent at its limit could block the work
  that frees it. A stop or a refusal never charges the other agent.
- `control.recovery_relay_charges` records what each relay charged, and to which
  peer. `control.recovery_relay_tombstones` keeps the signed end of a closed
  subject and costs 2 KiB. Neither table is exported.
- The custodian accepts one open quota reservation at a time. So a batch is
  saved in `control.recovery_relay_reclaim_batch` before its reservation, and a
  restart finishes that batch first. If the saved batch breaks a rule later, it
  deletes nothing and its reservation is completed as a change that freed
  nothing.
- During a custody outage nothing is deleted or refunded.
- These relays are never deleted: sender revocations, retention limits, removal
  and quarantine proofs, and first retention dates.
- Known limits: a continued worker job keeps its first and its last session relay,
  and an allocation whose limits were made stricter keeps its last limit relay.

The migrator can't create roles. **Before you migrate an existing database to
schema 82**, call `mycelial.services.operator.provision_relay_reclaim_role(operator,
migrator)` once with the cluster operator's settings. Without the role the
migration stops with `relay_reclaim_role_required` and changes nothing. After the
migration, call `grant_runtime` as usual. `provision_database` creates the role
for a new database. The migrator is a member of this one role. The restore check
accepts exactly that membership for the database owner and refuses any other.
Control archives use table set `control-v82`. Schema 83 uses `control-v83` and
schema 85 uses `control-v85`, both with the same tables.

Schema 86 (`0086_checkpoint_limits`) needs no new role. Call `grant_runtime` after
the migration. Control archives then use table set `control-v86`.
Schema 87 (`0087_goal_reclaim`) uses `control-v87` with the same tables.
Schema 88 (`0088_child_reclaim`) uses `control-v88`, schema 89
(`0089_action_reclaim`) uses `control-v89`, schema 90
(`0090_session_reclaim`) uses `control-v90`, schema 91
(`0091_worker_session_reclaim`) uses `control-v91`, schema 92
(`0092_authority_reclaim`) uses `control-v92`, schema 93
(`0093_membership_reclaim`) uses `control-v93`, schema 94
(`0094_allocation_reclaim`) uses `control-v94`, schema 95
(`0095_action_claim_reclaim`) uses `control-v95`, schema 96
(`0096_consent_reclaim`) uses `control-v96`, schema 97
(`0097_content_reclaim`) uses `control-v97`, schema 98
(`0098_finished_job_reclaim`) uses `control-v98`, schema 99
(`0099_acceptance_reclaim`) uses `control-v99`, schema 100
(`0100_closed_item_markers`) uses `control-v100`, schema 101
(`0101_session_markers`) uses `control-v101`, schema 102
(`0102_goal_markers`) uses `control-v102`, schema 103
(`0103_waiting_input_quarantine`) uses `control-v103`, and schema 104
(`0104_deletion_coverage`) uses `control-v104`, all also with the same tables.
Schema 105 (`0105_restore_gate`) uses `control-v105`, which adds the table `restored_holds`.
Schema 106 keeps this table set. It lets the gate know an event again by the digests of its names.
Schema 107 (`0107_administrator_recovery`) uses `control-v107`, which adds the table
`administrator_changes`: the history of each [administrator recovery](administrator-recovery.md).
Upgrade the custodian before the service: an older custodian refuses the signed summary of a
planned stop with this table.
Schema 103 only removes the quarantine rows that cleanup made for a task that waited
for its input. A received input without a known clock stays in quarantine. Schema 104
adds one function that tells the running agent if a deletion change has no record.
Schema 105 adds the gate of an agent that is built again from a restore. The gate has no
effect on another agent. Run `grant_runtime` after the migration, as for each schema.

## Provision, migrate and bootstrap

Use a dedicated, separately controlled PostgreSQL cluster per owner, with a
private database and separate runtime/migrator login for every agent. The network
and IdP have their own database credentials. The operator API
`mycelial.services.operator.provision_database(operator, runtime, migrator)`
accepts three validated `DatabaseSettings` objects. **This operation revokes
PUBLIC CONNECT/TEMP across the dedicated cluster's databases.** It must not run
on unrelated applications' shared clusters. It creates fresh roles/databases and
refuses adoption of existing ones; partial failure requires operator forward
repair, without destructive cleanup.

A database reference file has exactly the six `[database]` example fields above,
placed at the TOML root. Give the migrator its own role and protected password
reference, then run explicitly:

```sh
mycelial database migrate --migrator migrator.toml
```

Runtime startup never migrates. An existing database needs a stopped service and a fresh
backup: follow the [schema migration guide](migrations.md). Downgrade is unavailable.
Bootstrap uses the migrator engine and reviewed
principal records through the public operator API:

```python
from pathlib import Path
from uuid import UUID

from mycelial.identity import PrincipalIdentity
from mycelial.services.database import create_pool
from mycelial.services.operator import bootstrap
from mycelial.services.records import PrincipalRegistration
from mycelial.services.settings import load_database_settings, load_settings

settings = load_settings(Path("service.toml"))
migrator = load_database_settings(Path("migrator.toml"))
registration = PrincipalRegistration(
    identity=PrincipalIdentity(
        principal_id=UUID("00000000-0000-4000-8000-000000000301"),
        issuer=settings.trusts[0].issuer,
        subject="operator-reviewed-issuer-subject",
        client_id="mycelial-native-owner",
        kind="owner_human",
        allowed_scopes=frozenset({"owner:records:read"}),
    ),
    owner_id=UUID(settings.owner_id),
    agent_id=UUID(settings.instance_id),
    network_id=UUID(settings.network_id),
)
engine = create_pool(migrator, 1, control=False)
try:
    bootstrap(engine, settings, [registration], runtime_role=settings.database.role)
finally:
    engine.dispose()
```

Resolve the actual issuer subject/client from trusted enrollment information;
never copy caller assertions into this registry. For the network bootstrap,
provide registered `network_admin` and `network_service` records with exact
network bindings and pass their distinct IDs as `administrator_id` and
`network_service_id`. Bootstrap grants the runtime only required DML; principals,
instance binding and network-authority rows remain runtime read-only. Live
writable authority and atomic revocation/mutation fencing belong to ticket 07.

## Limits and transaction behavior

All database TCP connections use libpq `verify-full`. Agent ordinary/control
pools are 2/1; network pools 4/2, overflow zero, checkout timeout 1 s, connect
2 s, ordinary statement timeout 5 s, control statement/lock timeout 1 s and idle
transaction timeout 5 s. Readiness requires `fsync`, `full_page_writes` and
`synchronous_commit` on, a compatible schema, no privileged/inherited runtime
roles and no runtime database/schema CREATE or TEMP privilege.

Ingress enforces control bodies 1 MiB, headers 16 KiB/100 fields,
10 s request deadlines, 5 s TLS handshake and 2 s keepalive. Each connection sends
small packets at once (`TCP_NODELAY`): an answer leaves in two parts, and without this
option its body waits about 40 ms. The command wire
decoder enforces JSON depth 32 at the transaction seam. Network mutation routes
use the same bounded decoder. Compression and transfer encoding are rejected.
Each listener has eight bounded executor slots; cancellation retains the slot
until underlying work actually ends. Bodies over 64 KiB reserve one of eight
buffer slots per listener before receiving bytes. Actual bytes cannot exceed
the declared Content-Length, including while a request is incomplete.
Unauthenticated attempts are limited to 5/s burst 10 per source, authenticated
calls 20/s burst 40 per principal and aggregate requests 200/s burst 400.
Admission precedes malformed-header/path rejection; only successfully
authenticated requests refund the attempt reservation.

The transaction foundation validates body/path/receiver bindings, canonical
command content and integer expected revisions. A fresh proof must authenticate
every invocation. Same principal/command ID plus identical content returns the
committed result; changed content or stale revision returns 409. Trusted handlers
lock/mutate through the supplied transaction only, without external effects or
independent commits. Quota accounting, mutation and result commit atomically;
exceptions roll back all changes. The network enrollment, admission and directory
commands use this foundation; the operator harness additionally exercises generic
mutation rollback and revision races. Owner-domain mutations remain in later tickets.

Authority guards take one lock in the agent's database, the storage lock. It keeps each
permission change and each use of that permission in order. While one transaction holds the
lock, `locked_reads.py` asks an identical question once and gives each guard its own copy of
the rows. It keeps rows, never a decision: each guard still runs all checks, and each expiry
check uses the current time. A write, a savepoint or the end of the transaction removes the
rows. Use `read_locked` only when each writer of the table takes the storage lock first, and
never for a statement that reads a clock.

Ordinary control accounting is capped at 124 MiB, preserving the approved 4 MiB
safety reserve; ordinary payload is capped at 252 MiB, with a separate 4 MiB
administrative safety reserve within the unchanged 256 MiB payload total. Bootstrap metadata, replay proofs
and command receipts/results charge canonical logical bytes. This is the initial
storage foundation; the [durable delivery guide](delivery.md) describes inbox/outbox, physical disk
admission, coordinator fencing and reserved existing-control writes. JSON rejects duplicate keys, nonfinite numbers and invalid canonical values.
The pagination value type bounds pages to 25 by default/100 maximum and cursors
to 512 URL-safe characters. Network membership/directory pages are implemented;
owner record-list endpoints arrive in their owning tickets.

Errors expose only `requestId`, an allowlisted category and a generic message.
Required authority/transport outages return 503 and CLI exit 7. Invalid credentials
return 401 and CLI exit 3. No exception body, token, DSN or foreign record enters
the response. Request failure logs contain only request ID/category/status, with
128 in-memory entries and nonblocking stdout writes limited to 1/s burst 10.
An unavailable/full collector cannot block ingress. The harness bounds Docker
logs to three 1 MiB files. No raw access or exception logging is enabled.

## Owner SDK and CLI

Use the [human login profile](human-login.md) and a diagnostics audience/scope
registered by the operator. `DiagnosticsClient(control_origin, agent_id, login,
tls=verified_context).read()` uses `HumanLogin` to refresh and sign a fresh proof,
then strictly validates the returned record. The caller closes the client/login.
The CLI uses the same boundary:

```sh
mycelial auth login --profile owner.json
mycelial diagnostics --profile owner.json --url https://agent.example.test:8444/ --agent-id 00000000-0000-4000-8000-000000000402 --json
mycelial auth logout --profile owner.json
```

For private CAs add `--ca-file trust-bundle.crt`; this shared CA bundle must trust
both the configured issuer and service. `--ephemeral` runs login in the
same diagnostics process without persisting credentials. The native store and
refresh/logout concurrency rules remain those of ticket 03.

## Linux qualification and reproduction

The [service foundation workflow](../../.github/workflows/service-foundation.yml)
uses Ubuntu 24.04, CPython 3.14.11, Temurin 21.0.13+9, and the immutable Python,
PostgreSQL 17.12 and Keycloak 26.8.4 images in [images.lock.json](images.lock.json).
It builds the existing strict assertion provider. The IdP schema/import phase
uses an operator credential; the restarted issuer uses a distinct DML-only role,
certificate-verified JDBC, migration strategy `validate`, initialization disabled
and a bounded 1–10 connection pool. Tests deny that role DDL and deny application
roles access to the IdP database.

Agent service containers default to one CPU. On a slower test host, the fixed 5 s
cross-service freshness windows can expire under that cap and surface as 403/503.
`MYCELIAL_FIXTURE_AGENT_CPUS` (one of `1`–`4`) raises only the fixture's agent
container caps (trusted-process agents keep at least their usual 2); product time limits are unchanged. Record the value with any
results that use it; such runs do not qualify single-CPU behaviour. Likewise,
`MYCELIAL_FIXTURE_DATABASE_MEMORY` (`256m`, `512m` or `1g`) raises only the
fixture PostgreSQL container's 256 MiB cap, for multi-service modules that
otherwise get PostgreSQL killed for memory on some hosts; record it too. The fixture
also requires rootful Docker: rootless UID remapping fails its configuration
ownership check (`unsafe_configuration_file`).

On a disposable Linux Docker host, after frozen installation and native
Secret Service dependencies (`gnome-keyring`, `dbus-x11`), run:

```sh
.venv/bin/python -m tools.service_image
mkdir -p build
MYCELIAL_SERVICE_INTEGRATION=1 MYCELIAL_SERVICE_IMAGE=mycelial-service-compat:local XDG_DATA_HOME="$PWD/.runtime/service-credentials" dbus-run-session -- bash -e -c '
  .venv/bin/python -c "import secrets; print(secrets.token_urlsafe(32))" | gnome-keyring-daemon --unlock --components=secrets >/dev/null
  .venv/bin/python -m pytest tests/integration/test_services_postgres.py --tb=line --no-showlocals --junitxml=build/service-results.xml
'
```

The fixture generates disposable secrets and cleans up its containers. Keep
`.runtime/` private; upload only the workflow's safe JUnit and public manifests.
Image preparation exports frozen runtime hashes, downloads official PyPI wheels
with hash verification, and sends only public artifacts into an isolated context;
Docker build installs offline with network disabled. It does not send the checkout,
credentials or runtime directory to the daemon. The manifest records the service
wheel, requirements, Python image and seccomp hashes. The unmodified Apache-2.0
[Moby profile](https://github.com/moby/profiles/blob/6fe7deb1b9fb7c0397a4593480d7d22b9ee8caef/seccomp/default.json)
and its [license](../../deploy/third-party/LICENSE.moby-profiles) are vendored.

The actual service containers run nonroot with a read-only root, all capabilities
dropped, no-new-privileges, explicit seccomp, bounded CPU/memory/PIDs/tmpfs and
per-instance read-only mounts without a Docker socket. The harness verifies
effective cgroups/proc state, separate services, DDL/cross-database denials,
ordinary-pool/socket saturation with working control access, two-process command
races/deduplication, rollback, revision/body/principal denials, replay across
restart, native SDK/CLI success and outage semantics, unsafe schema/durability,
database outage and recovery, and a separately controlled owner cluster.

This host-networked Linux compatibility harness uses the approved binary libpq
extra. It establishes service-component behavior, not rootless topology, production
C-driver/image security, restricted job workers or complete deployment isolation.
No workers start and no worker credential-delivery path is enabled here. Ticket 05 adds [enrollment/directory routes](directory.md);
[06 adds durable delivery](delivery.md); 07 adds live authority; 15 adds restricted workers;
34 and later qualification tickets establish supported deployments and release
gates. Exact passing runs and acceptance mapping are recorded in the ticket Answer.
