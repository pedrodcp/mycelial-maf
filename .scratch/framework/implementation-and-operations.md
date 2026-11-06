# Q6 design: implementation and operations

Decision authority: user instruction on 2026-11-05 to adopt the remaining
recommended choices without further approval. Updated: 2026-11-05.
Status: Selected specification; implementation and qualification remain pending.

This closes the Q6 choices in [the specification](spec.md). The versioned
[API contracts](../../docs/contracts/v1/openapi.json),
[route catalogue](../../docs/contracts/v1/api-routes.json), and
[primary-source research](runtime-research.md) are part of this design.

## Runtime and packaging baseline

Use CPython 3.14, standard GIL build, PostgreSQL 17 (17.11 or newer patched 17.x),
Keycloak 26.8 (at least 26.8.1). Initially qualify Linux x86-64 with cgroup v2
and systemd; Python process mode supports trusted Linux/macOS development.
Free-threaded Python, Windows host security qualification, Kubernetes and managed
multi-region/HA control planes are outside this private v0.1 release.

| Responsibility | Selected qualification range |
| --- | --- |
| ASGI API / validation | FastAPI `>=0.162,<0.163`, Uvicorn `>=0.54,<0.55`, Pydantic `>=2.14.3,<2.15` |
| Database | SQLAlchemy `>=2.1.8,<2.2`, psycopg `>=3.3.8,<3.4`, Alembic `>=1.20.1,<1.21` |
| OAuth / JOSE / transport | Authlib `>=1.9.4,<1.10`, joserfc `>=1.8,<1.9`, HTTPX2 `>=2.16,<2.17`, compatible patched cryptography |
| CLI | Standard-library argparse, shared typed SDK/API client, keyring `>=25,<27` restricted to OS-native credential backends |
| Tests and quality | pytest `>=9.2,<9.3`, Ruff `>=0.17.3,<0.18`, mypy `>=2.4.1,<2.5`, uv `>=0.13.7,<0.14` |
| Protocol validation | Draft 2020-12 jsonschema and RFC 8785 canonicalisation, explicit format dependencies and strict wire checks |

These are selected compatibility lines, not a tested lockfile. M0 resolves one
exact hash-locked set and records container digests, OS/native-library versions,
transitives, Python patch and tool versions. Lock the build, test and runtime
groups with uv; CI uses frozen/locked installation. Every selected package must
be available from its approved source, support the chosen interpreter, and pass
advisory/reachability review and integration tests. No floating `latest`, silent
minor-line switch, unreviewed VCS dependency or compatibility downgrade. If a
selected version is superseded for security, stay within its qualified line or
record a reviewed compatibility change and repeat affected gates.

Authlib 1.9.4 is selected only for its published OAuth/PKCE/private-key paths,
which use joserfc. Framework authentication must never import legacy
`authlib.jose`; enforce a static import check and runtime startup assertion, typed
asymmetric keys and exact algorithm allowlists. The documented 1.9.5 legacy-JOSE
fix had a same-day publication discrepancy; do not depend on an unverified
artifact or describe 1.9.4 as universally unaffected. The exact advisory scope,
published artifact hash and versioned source are in [the research note](runtime-research.md).
Newer patched releases within the selected line are preferred after qualification.

Authlib supplies OAuth/PKCE/client authentication and joserfc supplies standard
JOSE operations. A narrow RFC 9449 adapter owns DPoP request/nonce/URI/token-hash
binding and durable replay orchestration; do not invent signature algorithms or
assume generic bearer-token middleware enforces DPoP. `private_key_jwt` assertions
use a fresh jti per attempt, exact registered client/issuer/audience, RS256 and
at most 30 seconds validity; override the helper's longer default. Keep original
HTTPX 0.28 only as an explicitly locked test dependency if required by ASGI tooling.
The keyring adapter accepts only macOS Keychain or Linux Secret Service; reject
plaintext/file fallback plugins and untrusted dynamically discovered backends.

Use one distribution, `mycelial-maf`, with the `mycelial` CLI and import package.
Deep modules cover contracts/SDK, identity, policy, goals/planning, collaboration,
execution supervision, persistence, knowledge/artifacts and HTTP/CLI adapters.
Domain modules depend on narrow storage/clock/transport/launcher interfaces;
PostgreSQL/HTTP/container implementations stay behind those seams. No external message broker,
Redis, Celery or external planner is needed for v0.1. Language-model integrations
are optional approved adapters, not a core service dependency. The initial protected
transport is a built-in bounded HTTPS broker. Custom adapter translation runs in
decision workers and emits a schema-validated operation for a registered destination;
it never receives credentials or arbitrary sockets. Approved operation manifests
pin input/output schemas, HTTP method/path families, secret handles and retry-safety
classification. Only the broker resolves those handles and performs current checks.

## Coordinator, events and database ownership

One Uvicorn process and one coordinator per agent instance, one agent identity
per instance. The network service is a separate process/container. Use async I/O,
durable inbox/outbox, a bounded scheduler and PostgreSQL wake-up notifications;
notifications are hints, never the event log. Recheck due durable work at least
once a second and after reconnect so notification loss cannot strand it. Persist
each event independently; coalesce reassessment wake-ups for the same goal without
dropping evidence or charging a replan when no revision is attempted. Do not hold
a DB transaction open across remote HTTP, worker execution or human approval.

Use one private database and unique runtime role per agent, a network-service DB,
and separate Keycloak DB credentials. A single owner may share a PostgreSQL server;
different owners use independently controlled clusters/credentials. Revoke PUBLIC
schema creation/cross-database access. Runtime roles have only their own DML and
sequences; separate owner-controlled migrator roles own DDL. Workers receive none
of these credentials. Keycloak operators are distinct from network administrators.

Separate `control` and `payload` schemas/tables in each agent DB. Observation
values, event payloads, request metadata/inline input, constraints containing data,
errors/evidence and result content belong in payload storage; control rows retain
safe references, lifecycle, usage, identities and digests. Apply the same separation
to network publication payloads. Control definitions are owner-private and backed
up only within their permitted lifetime. Never export a convenient joined view
as a control-only backup. SQL is parameterised; sort/filter paths are allowlisted.

Bound retained database growth as well as artifacts: per agent, 256 MiB of logical
payload bytes and 128 MiB of logical control bytes. Owner-approved ticket 07
correction (2026-11-06): reserve 4 MiB within the existing payload allowance for
bounded administrative safety event/result bodies, leaving 252 MiB for ordinary
payload admission; total payload remains 256 MiB. Independently reserve 4 MiB of
the control budget for stop/revocation/accounting metadata (ordinary 124 MiB,
total 128 MiB). Raw safety bodies stay in the payload schema and are charged to
payload usage; metadata stays in control usage. Exhausting either total fails
closed without acknowledgement. Unprocessed inbox and outstanding
outbox rows each have a 10,000-record admission limit. New regular records reserve
quota atomically before receipt/acceptance; quota exhaustion returns bounded 429/503
without acknowledgement or eviction of live safety records. The network service
uses the same 256/128 MiB initial logical budgets with per-principal admission
accounting so one client cannot monopolise the whole queue. Existing update/stop
transactions may use the appropriate control and administrative payload reserves. Quota changes require owner/operator policy.
Per authenticated publisher, admit at most 1,000 unprocessed inbox rows; network
publication payload/control budgets per agent start at 16/4 MiB within the global
network budgets. No client can obtain another principal's quota by changing body IDs.
These are logical serialized-size bounds, not exact physical PostgreSQL size;
monitor indexes/WAL/temporary files and reject new ordinary admissions at 80% node
disk use, preserving recovery headroom. At 90%, stop new work and notify the owner.
Keep payload cleanup and control operations available within remaining capacity;
if required state cannot be persisted, fail closed under O3. Never discard live
counter/tombstone state to make room for more work.

SQLAlchemy owns pooling: per agent, ordinary pool 2 plus reserved control pool 1,
both max-overflow 0. Network ordinary/control pools are 4/2; Keycloak's reference
DB pool maximum is 10. Shared 50-agent benchmark uses PostgreSQL max_connections
200, budgets 166 application connections and retains operator/migration headroom.
Independently hosted clusters size their own totals. Pool timeout 1s, ordinary
statement timeout 5s, control statement/lock timeout 1s, idle-in-transaction timeout
5s. Enable pre-ping; it does not repair an interrupted transaction.

Use READ COMMITTED plus explicit per-goal/capacity/allocation/approval row locks,
monotonic revisions and unique keys. Serialise shared usage updates and exact
dedup bindings in one transaction. Use transactional outbox/inbox claims, leases
and fencing generations; short coordinator leadership renewal is 2s with a 10s
lease. Losing leadership blocks fresh dispatch. Runtime replicas are not a v0.1
availability feature, but duplicate/restarted processes still cannot act on stale
claims. Keep fsync, synchronous_commit and full_page_writes enabled. Retry only
classified transaction-safe failures, at most two additional attempts, without
repeating an uncertain external effect.

## HTTP/API and CLI contract

[openapi.json](../../docs/contracts/v1/openapi.json) is the authoritative route,
request/response shape and audience catalogue. Schema references resolve only to
the repository bundle. HTTP success acknowledges the documented record, not goal
achievement or external execution. A `202 ApiReceipt` for peer messages means
durable receipt; inspect the request decision separately. A task cancellation's
202 means requested, not confirmed stopping.

All mutations bind their body command/message/event identity to the authenticated
principal and canonical content. Same ID/content returns the same record, changed
content returns 409. Server-owned principal/owner/receipt/revision fields are
derived or checked against trusted records, never assigned authority from a body.
Path/body agent, network, task and request IDs must agree. Update commands use
expectedRevision. An initial creation has revision zero unless its record schema explicitly starts
at one (`MembershipRecord`); creation still compares against absent revision zero.
Stale updates fail 409.

Peer message delivery additionally checks kind-specific scopes (`peer:work:request`,
`peer:task:input`, `peer:task:cancel`, `peer:task:report`, and request relationships).
Network-service membership events use the stored service principal and
`network:membership:publish`, not an invented approved-agent membership. Other
events require their registered publisher/type scope and source binding. Initial
agent scopes include enrollment/directory publishing, message delivery, artifact
transfer and disclosure request/claim/read; scopes never replace record checks.
Owner-local event ingestion uses a separately scoped `owner:event:publish`
principal at the owner endpoint. It does not make that publisher a network agent
or grant it goal/policy-management rights. Network administrators can list the
membership review queue; ordinary agents see only permitted status/directory facts.

Membership verification binds queryId/network/exact requested IDs to an
authenticated fresh response. Batch maximum 50 is a query-size limit, not network
capacity. Enrollment/status exceptions reveal only permitted facts. Directory
pages default to 25 entries, maximum 100, with opaque cursors and bounded filters;
capability bodies are fetched separately by immutable identity. Directory selectors
are exact `agentId`, `name`, `version`, `sha256` and `availability`; name/version
selectors are bounded to 2048 characters and the whole query to 4096 bytes.
Unknown/duplicate fields are rejected. Cursors bind caller/network/resource/filters
and grant no authority; every page rechecks current stored authorization. Owner record lists
use the same pagination convention. No unbounded query/export endpoint.

Use HTTP 400 invalid request/version, 401 invalid credentials/proof, 403 denied
authorised operation, 404 unknown or undisclosed foreign record, 409 identity/revision
conflict, 410 authorised expired content, 413 oversize, 429 bounded overload and
503 unavailable required authority/storage. `ApiError` exposes a request ID and
safe code/message, never traceback, token, private rule or cross-owner existence.
Retry-After is advisory. Disable CORS by default. Reject compressed request bodies
in v0.1; cap headers at 16 KiB and 100 fields, control body at Q4 limits, request
read time at 10s, and artifact time at Q5 limits. Invalid or oversized content is
rejected before expensive parsing/handler launch. HTTP ingress concurrency is 32
per agent (four reserved control slots); network ingress is 128 (eight reserved).
Unauthenticated traffic is limited to 5/s per source IP, burst 10, plus aggregate
limits; only configured proxies supply source identity. Active client quota uses
the registered principal, not an untrusted header.

The CLI exposes `auth login/logout`, `network enroll/status/members/directory`,
`membership approve/suspend/remove`, `goal submit/list/show/suspend/resume/cancel/budget`,
`task list/show/cancel/result`, `approval list/show/grant/revoke`,
`definition register/activate/revoke`, `artifact put/get`, `knowledge list/show`,
`performance list`, and `diagnostics`. All commands call these APIs with their
appropriate profile and SDK types. Files remain local inputs until an explicit
permitted upload. Human login is browser PKCE/MFA, not password collection.
`event publish` uses the separately scoped owner/peer ingestion profile. `task result`
uses the owner result endpoint: the runtime retrieves a retained local result or
mediates an authorised peer fetch with its own agent credentials and all disclosure
checks. CLI callers never receive or forward the agent's identity token.
Store user refresh material/bound keys in OS credential storage; without a suitable
store use an explicit ephemeral session, not a plaintext token file. Automation
uses separate scoped private-key service credentials, never an agent promoted
to owner. Provide `--json`, bounded pagination, command IDs and expected revisions.
No command silently grants an approval. Default commands return promptly;
`--wait` has a finite 600s default bound, and interrupting it does not cancel work.
Exit codes: 0 successful command/read, 1 operational error, 2 invalid CLI input,
3 permission/authentication denial, 4 unavailable/not-found content, 5 conflict,
6 expired work/content, 7 unavailable dependency, 8 local wait timeout, 130 interrupted.

`ApiReceipt.commandId` uses the incoming messageId for peer envelopes; receipts
can be read only by their submitting principal or authorised owner. Their status
paths resolve to the receipt endpoints; business acceptance/status is read through
request/task endpoints. Registering a definition does not activate it. For bodies
with a self `definitionRef`/`handlerRef`, compute the semantic digest after replacing
that self reference with top-level name/version and omitting its sha256; hash all
other semantic fields. This avoids a circular digest. Bodies already containing
name/version use their complete canonical body. Exact registered definitions are
retrievable by name/version/digest for owner review.
Handler registration binds installed image/entrypoint/profile and typed I/O.
Capability handlers additionally bind the exact advertised contract and matching
I/O schemas. Decision roles must satisfy the framework's fixed output schema for
that role as well as any tighter application schema; an owner-supplied permissive
schema cannot make an invalid decision/result trusted. Code installation remains
an operator action outside normal peer/API content transfer.

## Original-owner disclosure protocol

`RetentionBinding.originRefs` identifies original data authorities by stable
agent/artifact/owner/content identity. Before any new peer recipient, the sender
obtains a `DisclosureRecord` online from each original authority for the exact
transfer ID, source, sender/recipient, content digest, purpose, context and expiry.
Each request also binds the exact broker action ID. A repeated lookup/claim returns
the same record and never creates a fresh dispatch permit. Retrying a partial
object after a consumed/failed dispatch needs current retry permission and a new
action-bound disclosure decision, including a fresh approval where required;
the artifact/transfer identity can stay stable for storage deduplication.
The original authority verifies its own origin registry and current owner policy
or exact single-use approval. A claim about origin or derivation is not permission.
Approval also requires compatibility with the v1 minimal-control retention terms;
data retention cannot be used as an implicit excuse to keep unauthorised payload
or derived content in safety records.
Newly derived content keeps all relevant origin references and requires their
permission; policy may explicitly authorise that transformation/disclosure.

The receiver authenticates/claims each approval online against that authority's
trusted directory endpoint. Claims are bound to recipient and exact request hash,
idempotent for the same transfer, and unavailable to another caller. The original
authority serialises claims, revocation, policy changes and approval consumption;
no portable unsigned record is accepted as authority. If any authority is unknown,
unavailable, suspended or denies, transfer waits or is refused. Enrollment/status
queries do not create an exception for disclosure. If all parties are local to
one agent the same broker/policy ledger can enforce the check without HTTP.

The transfer deadline is no later than task/input authority, content retention
and disclosure expiry. Recheck live authority/membership during active streams
at most every five seconds and at chunk/read boundaries; stop further bytes once
expiry/revocation is known. Bytes already sent cannot be recalled. Sender/receiver
hosts can lie about their implementation; this protects compliant enforcement,
not guaranteed deletion or honest lineage on a malicious external host.

## Linux deployment and worker channel

Reference deployment uses rootless Docker Engine 28 or newer patched compatible
Engine/CLI, pinned image and OS manifests, cgroup v2/systemd and a dedicated
unprivileged supervisor account. Readiness verifies effective memory/CPU/PID and
syscall restrictions; fail closed if unsupported/ignored. Do not promise per-job
AppArmor in this rootless profile. Rootless containers still share a host kernel.
See [research evidence](runtime-research.md) for the upstream limitations.

Agent containers have one identity, read-only images, non-root UIDs, dropped
capabilities, no-new-privileges, a verified seccomp profile, 256 MiB memory and
1 CPU reference limits. The network service uses 512 MiB / 2 CPUs. Worker jobs
use 1 CPU / 256 MiB / 64 processes, readonly input, 64 MiB noexec tmpfs and 16 MiB
bounded output/scratch. Disable worker networking/host namespaces/devices and
mount no engine socket, DB directories, unrelated volumes or credentials. Extra
approved profiles can raise resources explicitly. Launcher-wide worker limit is
64 with a bounded queue of 32; host saturation returns busy/never-started evidence,
not fabricated success. Reserve stop/control capacity outside that queue.

The owner-controlled launcher is a host user service outside agent containers.
Agents reach a narrow mTLS control endpoint with per-agent certificates. It accepts
only exact WorkerJob IDs/generations, installed handler/launch-profile references,
validated artifact IDs and deadlines. Images, entrypoints, mounts, identities and
resources come from its operator-approved catalog; no arbitrary shell/host path
arguments from agents. It does not expose a general Docker API.

Workers communicate through length-bounded stdin/stdout JSON frames relayed by
the launcher over the authenticated control channel to the broker; stderr is a
bounded untrusted log stream. This works with worker network disabled. The
launcher binds the stream to its session/job/generation; a worker cannot acquire
authority by sending another session ID in JSON. Decision roles receive no action
operation. Broker requests carry the existing context and are re-authorised for
each action. Stage only authorised input under per-job private paths; do not
interpret artifact IDs as paths or follow symlinks. Engine attach/control state
and credentials stay outside workers and the agent privilege boundary.

`WorkerChannelFrame` is UTF-8 JSON preceded by a four-byte unsigned big-endian
length, at most 1 MiB per frame and within the job's total output bound. Sequence
numbers start at zero per direction and increase strictly on the bound stream.
Invalid/oversized/stale frames fail the job; stdout is never treated as executable
commands. Inputs/results exceeding the frame limit use staged artifact references.
Bound action frames to 20/s per job, burst 40, with at most 32 queued frames;
decision workers cannot send action_request frames at all.

The supervisor enforces deadlines even when the agent runtime is down. On stop:
block fresh broker actions, request cooperative exit for at most five seconds,
then force-stop and inspect within another five seconds. Report stopped only with
observed evidence; engine/host failure remains unknown and retains reservations.
Clock drift over five seconds or missing trustworthy time disables fresh protected
operations; task/approval/input deadlines have no token-leeway extension.

## Secrets, networking and identity bootstrap

Keep agent/client/proof, owner automation, DB and mTLS keys in owner-controlled
secret storage, injected as protected read-only files/tmpfs, never image layers,
source, model context, URLs or ordinary logs. OS credentials/mount permissions
are checked at startup. Separate owner/network realms, audiences, principals and
admin/operator duties as Q3 requires. Bootstrap operators provision registered
network clients/public keys, owner mappings and the sole administrator explicitly;
normal agent enrollment cannot self-assign identity, owner or administrator.
Each separately controlled owner provisions its own management issuer and storage.

Framework Keycloak clients require DPoP; configure access-token-only purpose marker, exact
audiences/client mappings and the human `mycelial:mfa` ACR mapper in access and
ID tokens. Enforce Minimum ACR with an actual two-factor browser flow and PKCE
S256; Default ACR alone is insufficient. Disable implicit/password grants and
self-registration/client registration paths not explicitly needed. Service
accounts use private-key authentication and narrowly assigned scopes. Strip
unwanted default audiences and never map arbitrary realm roles into owner access.

Use trusted fixed issuer/discovery/JWKS endpoints, bounded responses (256 KiB),
no automatic redirects, one unknown-key refresh per 30s per issuer and bounded
negative caching. Default trusted JWKS age/refresh is 300/60s; planned issuer-key
overlap is at least access-token lifetime plus leeway (305s reference), unless
compromise requires immediate revocation. Proof replay rows survive restart for
120s and consume atomically; do not persist raw JWTs/proofs. Known revocation
blocks fresh work even while signatures remain valid.

Expose only TLS API ingress; management paths can be placed on a separately
restricted listener. Trust forwarded headers only from pinned ingress addresses.
Validate certificates/hostnames; local development uses an explicit local CA.
DB/IdP-admin/launcher ports stay private. Owner-controlled encrypted volumes
protect DB/artifact/backup storage; document the verified device/provider boundary.
No blanket claim of physical erasure follows from deleting a file.

Workers have no direct egress. Broker adapters use exact owner-approved HTTPS
origins/ports/path families, scoped secret handles and `trust_env=False`; redirects
are disabled by default. Revalidate DNS results and actual connection addresses,
including IPv6/mapped IPv4, on each connection and approved redirect. Deny metadata,
loopback/link-local/private destinations unless an exact legitimate private service
is explicitly configured; no generic peer-provided URL fetch. Use TLS SNI/hostname
validation against the configured origin, not an attacker-selected address. Default
connect/pool timeout 3/1s, read/write 30s, total 30s clamped to current authority;
artifact streams use their stricter Q5 bounds. Returned content stays untrusted.

## Migrations, upgrade and recovery procedures

Alembic migrations are explicit operator jobs, one migrator lock per DB; no runtime
DDL privilege or auto-migration at startup. Use expand/backfill/contract changes,
versioned schema compatibility checks and recorded resumable backfills. Stop affected
dispatch/admission for incompatible transitions, take a permitted backup, migrate,
verify counts/invariants and probes, then reopen. Prefer compatible image rollback
or forward repair; never blindly downgrade a schema or replay old external actions.

For capability upgrades, mark affected bindings draining and withdraw new directory
availability, reject new requests for the unavailable exact contract, wait for
accepted jobs/validators/checkpoints using it to settle or confirm cancellation,
then install/activate the replacement digest and republish. Retain original terms.
A shared library/image/handler change drains every dependent capability/method;
dependency manifests identify the full set. A runtime-wide incompatible change
drains the whole agent. Security stops override waiting for graceful upgrades.

Run encrypted control-only logical backups hourly with a seven-day maximum,
schema/lock/build manifest and checksum, outside agent/worker credentials. Export
only explicitly allowlisted control tables/columns with their shorter retention
filters, using a dedicated read-only exporter. Encrypt with pinned maintained age v1
under the owner's recipient key; key custody is separate from backup objects. Sign
the canonical `BackupControlManifest` plus ciphertext digest using an owner-controlled
Ed25519 backup signing key via the maintained cryptography library. Keep its trusted
public-key registry independently of the backup. The detached signed manifest records
the encrypted archive's digest; it is not embedded recursively inside that archive.
Encryption alone does not identify
an authorised backup writer.
No broad physical snapshot/WAL/payload backup is enabled by default. Make off-host
copies only under explicit owner destination policy. Target a one-hour control RPO
and one-hour restore RTO to safe read-only control service on the reference host;
resuming uncertain external work has no invented resolution deadline. These are
future drill gates.
The reference host reserves a 20 GiB encrypted-backup budget. Seven days is a
maximum lifetime, not guaranteed storage of every hourly full export: rotate older
permitted backups under the explicit storage policy while preserving the latest
verified copy and room for a new one. Export/encrypt as a stream; never leave an
unprotected plaintext archive. Failure to create a verified current backup is an
owner-visible fault and fails the RPO gate, not a reason to silently claim success.

Restore into isolated storage with egress/dispatch disabled, verify authenticity,
checksum/schema and current expiry, then apply independently retained deletion,
revocation and operator-fencing records. Revoke all restored worker sessions and
old coordinator claims. Missing latest ledgers or deletion evidence blocks fresh
affected authority until reconciled; stale backups cannot prove safe non-execution
or restore a deleted payload. Quarantine content if deletion history is unavailable.
Payload loss is explicit. Requery live membership/identities, reconcile supervisor,
allocations, child tasks and external effects, run probes, then enable only proven
safe work. A backup is not proof that later usage never occurred.

Lost sole-admin recovery is an explicit offline operator procedure: fence normal
admin changes, authenticate the operator through protected IdP/host recovery,
verify the replacement registered MFA principal, increment the authority revision,
revoke old sessions/keys as appropriate, append an audit record, and reopen with
one administrator. Lost accounting/unknown remote jobs are retired only after
fencing the old authority and preserving no-replay/no-reuse tombstones; never free
potentially active remote capacity just because an operator wants cleanup.

Expose coarse local-only `/health/live` and `/health/ready`; owner diagnostics
reports safe fault codes, version/schema and profile. Readiness is false for
unusable storage/identity configuration, unsupported isolation, restore quarantine
or unsafe schema. Dependency outages can show degraded/read-only state while
blocking affected operations. Emit bounded structured metrics/logs for queue and
reservation counts, latency, event lag, worker starts/stops, auth/membership denials,
cleanup failures and uncertain effects. No raw content, credentials or private
policy text. Redact URLs/headers/exception data before logging; bound disk usage.

Release v0.1 is a private preview. Public registry publication, public licensing,
multi-owner hosted operations and paid infrastructure changes are separate future
decisions; no public release is implied by completing this specification.

Additional primary sources: [OS credential storage backends](https://pypi.org/project/keyring/)
and [age encrypted file format/tool](https://github.com/FiloSottile/age).
