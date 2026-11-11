# Durable delivery and bounded recovery

Ticket: [06 — Deliver messages durably under bounded capacity](../../.scratch/framework-implementation/issues/06-durable-bounded-delivery.md).
Authority: [Q6 operations](../../.scratch/framework/implementation-and-operations.md)
and the [v1 OpenAPI/contracts](../contracts/v1/README.md).

## Public surface and authority

`POST /v1/owner/agents/{agentId}/events` uses the **public/ordinary TLS origin**,
with the owner audience, fresh DPoP, `owner:event:publish`, a registered owner
human/service and an immutable operator-installed source/type binding. Its owner
path does not put publishers on management sockets, executor slots or DB pools.
Within the unchanged shared attempt/rate limits, ordinary traffic cannot consume
the final two per-source burst permits or final forty aggregate burst permits.
It returns `202 EventReceipt` only after the event, inbox row, receipt, source
identity and quota charges commit. This grants no goal-management permission.

Source/event IDs and type name/version are nonempty strings, maximum 256
characters. Bodies retain the existing 1 MiB/depth-32 wire limit. The exact
registered local JSON Schema validates payloads in the shared credential-free
helper (one helper per service process, 5s wall deadline, bounded CPU and Linux
256 MiB address space). No remote schema retrieval occurs. Validation finishes
outside SQL; the transaction rechecks the source binding and owner permission.
Schema/type installation is an operator action, not peer-controlled code.

The deduplication key is authenticated principal + channel + source + event/message
ID. RFC 8785 canonical content binds that key: unchanged retry returns the original
receipt, changed content returns 409. Retried events preserve their source times.
Receipts remain evidence of original delivery; their initial `pending` state does
not report later business decisions. Receipt sequences order local event delivery.

`GET /v1/owner/agents/{agentId}/receipts/{commandId}` uses the **control origin**,
`owner:records:read` and the stored owner relationship. It returns a peer
`ApiReceipt`; its `commandId` is the original `messageId`. If two submitting
principals used the same ID, an ambiguous owner lookup returns safe 404. Receipt
status paths address the original peer receipt route; clients validate that path
without automatically following or changing transport trust.

Peer message/event HTTP routes remain unavailable until live-membership and
request-relationship gates are implemented in 07/13. The explicit PostgreSQL
compatibility seam `DeliveryStore.receive_message(connection, identity, content)`
checks the registered agent, kind-specific scopes, network, sender and recipient,
and durably records the same approved `ProtocolMessage`/`ApiReceipt` shapes.
A trusted caller must authenticate and check the current request relationship
before using it. The service does not expose this lower-level seam over HTTP.
Network membership-event ingestion is likewise deferred to its authority ticket.

## Provisioning and physical disk admission

Upgrade explicitly with the migrator, then call the existing operator
`grant_runtime(connection, runtime_role)` in a migrator transaction. Startup never
migrates or expands its privileges. Migration `0003_delivery` creates safe control
receipts/claims/counters, separate `payload.deliveries`, immutable event-source
bindings, the coordinator lease and operator-owned disk telemetry. Runtime has
no INSERT/UPDATE/DELETE/TRUNCATE permission on source or telemetry tables;
readiness rejects these grants and missing delivery DML.

Run a monitor **on the PostgreSQL node** over every data/WAL/temp filesystem. The
monitor reports the maximum used percentage every ten seconds. Create a distinct
monitor login/credential with database CONNECT and only:

```sql
GRANT USAGE ON SCHEMA control TO storage_monitor;
GRANT SELECT, INSERT, UPDATE ON control.storage_pressure TO storage_monitor;
```

Give it the same verified-TLS database-reference format as the service guide,
with its protected monitor password file. From the frozen operator checkout:

```sh
.venv/bin/python -m tools.storage_monitor --database monitor.toml --filesystem /var/lib/postgresql/data --filesystem /var/lib/postgresql/wal
```

Select the actual existing mount paths; include separate temporary tablespaces.
Do not run this on a remote SDK host or fabricate low disk values. A missing,
future-dated or more-than-30-second-old sample closes ordinary admission. At
80% use, new ordinary writes are refused; at 90%, new processing/dispatch stops
and owner diagnostics become `degraded` with `storage_pressure`, while the control
listener and durable existing-control writes remain available, including after
restart with stale/missing/high-pressure telemetry. Hard schema/identity/durability
startup checks remain mandatory; work readiness is separately degraded. Failed writes
always fail closed, including within the reserve. Configure owner monitoring of
that diagnostic fault; this ticket does not add an email/notification service.

With current telemetry and an already registered scoped owner principal, install
an immutable source through the operator API:

```python
from mycelial.services.operator import register_event_source

register_event_source(
    migrator_engine, publisher_principal_id, "inventory", "inventory.changed", "1",
    {"type": "object", "properties": {"revision": {"type": "integer"}},
     "required": ["revision"], "additionalProperties": False},
)
```

The same binding/schema is idempotent; changing it conflicts. A new type version
is a separate registration. Installation cannot create a principal or expand its
scope. Dynamic authority changes are a later feature.

## Capacity, processing and uncertainty

Global unprocessed inbox and outstanding outbox limits are each 10,000; per
principal each is 1,000 (the outbox adopts the conservative publisher default).
Counters, serialized logical bytes and records commit together under the shared
storage lock. Full queues refuse new records without acknowledgement or eviction;
committed retries remain readable. Completed rows release queue slots but retain
identity/receipt/payload accounting until explicit retention implementation.
No automatic deletion of live replay, receipt, uncertainty or counter records
makes room for new work.

Ordinary control bytes remain capped at 124 MiB of the total 128 MiB, leaving
4 MiB for existing update/stop/accounting. Payload remains capped at 256 MiB.
Trusted installed control handlers can construct `CommandLedger(store, safety=True)`;
this requires the reserved control pool, forbids creation mode, rechecks authority
and preserves durable command/revision/result bindings. It bypasses ordinary
admission and can use the reserve, while keeping the payload ceiling and actual
storage failures authoritative. The flag never comes from a request. Cancellation
handlers and remote stopping semantics themselves remain in 17.

Every coordinator process gets a new holder UUID. PostgreSQL grants one monotonic
generation with a 10s lease; renewal is due every 2s. Ordinary service maintenance
polls every second; `pg_notify` is a hint, never the durable log. A disconnected
process reacquires by generation and cannot revive its expired lease. A local
monotonic deadline conservatively includes DB acquisition/commit time.

`process_one` locks/fences the coordinator and next inbox record, then commits
trusted local handler SQL, at most 25 exact outbox intents, and processing marker
in one transaction. Handlers must not perform remote I/O, wait for humans or
commit independently. Rollback leaves the original inbox item pending.

`dispatch_one` commits an `uncertain` attempt, claim lease and attempt generation
before closing SQL and invoking the bounded trusted transport. The transport
must perform the owning feature's current authority checks and fresh DPoP. A
returned typed receipt must bind the exact message/content/recipient; stale
coordinators cannot settle it. Failed/lost responses retain uncertainty and
outstanding quota; a successor retries only the same immutable message ID.
An attempt committed before a lease change is in flight, not evidence that an
external effect occurred or stopped. These semantics never authorize repeating
arbitrary external operations.

The production coordinator maintains leadership but has no domain handlers or
outbound transport installed yet. Events remain durably pending. The compatibility
`poll(handler, transport)` discovers durable due work without notifications and
bounds each pass to 25 iterations. Actual event-driven planning, protected-action
dispatch and task execution arrive in their owning tickets.

## SDK and CLI

Use a separately scoped [owner login profile](human-login.md). This synthetic
submission retains its source-provided event ID across retries:

```json
{"sourceId":"inventory","eventId":"revision-42","typeRef":{"name":"inventory.changed","version":"1"},"payload":{"revision":42}}
```

```sh
mycelial event --profile owner.json --url https://agent.example.test:8443/ --agent-id 00000000-0000-4000-8000-000000000402 --submission event.json --json
mycelial receipt --profile owner.json --url https://agent.example.test:8444/ --agent-id 00000000-0000-4000-8000-000000000402 --command-id 00000000-0000-4000-8000-000000000499 --json
```

These example ports are the ordinary/public and control origins respectively.
Use `--ca-file` for explicit private trust. `--ephemeral` uses a memory-only
browser session. SDK `DeliveryClient(origin, agent_id, session, tls=...)` accepts
human or scoped service sessions. `publish_event(bytes)` uses the ordinary
origin; `read_receipt(command_id)` uses a client configured with the control
origin. Each invocation obtains a fresh proof without changing business IDs.
Safe errors and CLI exit codes match the existing network/diagnostics surfaces.

## Qualification boundary

`tests/test_delivery.py` verifies canonical bounds, local schema validation,
response substitutions and fresh SDK proofs. `tests/integration/test_delivery_postgres.py`
uses real verified-TLS PostgreSQL, private roles, the pinned issuer and service
container for duplicate/conflicting/source denials, process races, rollback,
fenced leadership, notification-free recovery, uncertain sends, queue/logical/disk
exhaustion, reserved control writes, outages/restart and HTTP/SDK/native CLI.
The harness samples the actual PostgreSQL container filesystem; the disposable
CI runner removes unrelated preinstalled Android/.NET/Haskell SDKs to establish
real disk headroom without weakening admission thresholds. Capacity counter
injection places transactions at the exhaustion boundary without thousands of
schema-helper launches; admission/race/rollback remain real runtime transactions.

The [service workflow](../../.github/workflows/service-foundation.yml) runs the
existing service/directory suite and enables `MYCELIAL_DELIVERY_INTEGRATION=1`.
Quality and service checks also run on `codex/**` pushes so qualification can
finish before a PR is opened. Only safe JUnit/public manifests are uploaded.
Exact results and acceptance contributions belong in the ticket Answer. This
harness does not establish production topology, cancellation/execution,
retention/restore, benchmark or whole-release qualification.

## Retention-safe custom events

The ticket 29 retention boundary limits custom event payloads to finite,
operator-registered non-sensitive signals. Source schemas use a top-level `enum`
or `const`; open-ended string/object/number content schemas are rejected at
registration and receive time, including previously installed broad grants.
The source owner must choose non-sensitive constants. This is an explicit
signal catalogue, not automatic detection of secrets hidden in signal labels.

`EventSubmission.contentRefs` can carry at most 16 opaque artifact references.
An event reference never grants content access, disclosure, execution or fresh
knowledge authority. Consumers must resolve retained bytes through the ordinary
current-authority and original-owner disclosure boundaries before use. Raw values
belong in retained content, with authenticated provenance and absolute expiry.
Existing publishers with open-ended grants must register a new finite source/type
binding; immutable source grants are not silently reinterpreted.
