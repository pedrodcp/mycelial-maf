# Bounded retained artifacts

Ticket [26](../../.scratch/framework-implementation/issues/26-bounded-artifact-streaming.md)
implements an installed storage/transfer compatibility seam. An application must
explicitly install `ArtifactStore` for one private agent volume and database.
The task-bound peer input and bounded result routes added by tickets 58–59, and the
owner file routes added by ticket 34, are described below; there are no public
artifact URLs and no remote URL fetching. The installed `artifact_cli.execute`
adapter exercises explicit owner `put/get` file operations without exporting or
forwarding agent credentials. Production adapters and integrated deployments
remain qualification work.

## Private upload and read

The operator creates an existing directory owned by the runtime UID with mode
0700 on its private encrypted storage. `PrivateVolume` pins that directory by file
descriptor and refuses a symlink root. Operators must dedicate it to the same
agent database across restarts; changing it does not recover missing objects.
Mode/UID checks do not establish physical encryption or device durability.

`ArtifactStore.put` authenticates the current owner with
`owner:artifact:manage`, requires an active owner policy, and registers original
opaque bytes under that owner. The execution context is a validated label, not
permission to execute work. Only original local uploads are supported by this
adapter. Derived data must use its installed provenance-aware ingestion adapter;
peers cannot assert original ownership or choose retention through this API.
The separate `allow_minimal_control` consent defaults to false, preventing peer
disclosure until the original authority permits its control-retention terms.

```text
reserve declared bytes + transfer slot under the database admission lock
  → exclusively create private generated staging object
  → accept bounded opaque chunks under current owner and fixed deadlines
  → verify exact length and SHA-256; fsync file
  → rename and fsync directory
  → durably commit manifest + original identity/provenance
  → allow guarded reads
```

An exact existing identity is idempotent; changed bytes, size, context, media
type, classification, retention or initial consent conflict. Retries never
refresh collection time. Incomplete objects return not-found. Expired content
returns expired even if its file remains. Missing/unsafe storage returns a safe
unavailable outcome. No upload acknowledgement marks a task input delivered or
makes a task ready automatically.

`ArtifactStore.open/manifest` require the current owner. `OriginStore.describe`
can resolve large-object provenance for original-authority decisions without
loading bytes. Inline consumers still use `OriginStore.load`, which refuses
file-backed objects rather than substituting empty input. Manifests and origin
provenance remain in excluded payload tables; control tables retain only safe
identity, digest, quota and lifecycle markers.

## Owner files over HTTPS

An owner can send and get an original file through the control listener. Set
`artifact_volume` on the agent service; without it the routes answer 503. The sign-in
needs `owner:artifact:manage`, and `put` also needs `owner:records:read` to find the
active policy.

```text
mycelial artifact put --profile <owner-profile> --url <control-origin> --agent-id <id> \
  --artifact-id <new-uuid4> --goal-id <id> --file <file> --classification internal \
  --delete-by 2030-01-31T12:00:00+00:00
mycelial artifact get --profile <owner-profile> --url <control-origin> --agent-id <id> \
  --artifact-id <id> --file <new-private-file>
```

The SDK has the same steps in `ArtifactClient`: `declare`, `upload`, `read` and `download`.

- **Declaration.** It describes one original file of this owner under the active policy.
  Another owner, a derived source or another policy is refused. The service holds it in
  memory for at most 120 seconds; it reserves no storage. The service sets the collection
  time and can make the deletion time earlier, never later.
- **Upload.** `ArtifactStore.put` does the same checks as for a local file. Send the same
  file with the same identifier again after an uncertain result. Other bytes for that
  identifier are a conflict.
- **Download.** Each chunk has new authority and expiry checks. If a check fails after the
  first chunk, the connection ends before the announced length, so the SDK and the command
  refuse the file. The content type is always `application/octet-stream`; the media type in
  the manifest is only a label. `get` writes a new private file and never replaces a file.
- **Limits.** The bounds in the table below apply. Peer and owner transfers share the two
  stream places. File work uses the ordinary workers, so it does not hold owner control.
- **Not included.** A file that is sent this way has no control-retention consent, so it
  cannot be disclosed to another agent. Received task inputs are not readable here.

## Disclosure

An installed `DisclosureBroker` may receive `artifacts=ArtifactStore(...)`.
Its existing authenticated context adapter still defines the exact permissible
artifact, action, recipient, purpose and original task/goal authority. It prepares
and claims original decisions using pinned TLS/DPoP clients and persists a
non-reclaimable local dispatch claim before opening the file. There is no new
portable permission or caller-selected endpoint.

Every read rechecks all original authorities, memberships, current policy,
consent, context, action claim, retention and task/input/disclosure deadline.
A guard older than five seconds cannot release bytes. Checks run before and
after local file I/O, including on a slow guard. No bytes are released while idle;
the next read rechecks authority and idle/total deadlines. Known withdrawal
blocks the next byte. Previous bytes cannot be recalled.

The installed target transport uses the recipient's original-authority claim and
verification interface. Recipient claims alone cannot replay a consumed sender
action. A partial or uncertain dispatch requires ordinary current retry authority
and a fresh action/disclosure decision; the object identity may remain stable.
A delivered sender receipt describes byte handoff, not remote durable commit,
input delivery, execution, or deletion. The target transport must verify and
commit its own received object before acknowledging durable input.

## Received task inputs

Ticket [54](../../.scratch/framework-implementation/issues/54-received-artifact-ingress.md)
adds the provider side of a disclosure. The installed receiving transport passes
the `DisclosureOffer` and its stream to `ReceivedArtifacts.receive(offer, stream,
max_bytes=...)`. That call commits the bytes as a **received** object and returns
the durable-input receipt. The receipt confirms byte custody only. It is neither
acceptance nor execution, and it does not mark the task ready.

```text
offer must address this agent and an open accepted task (task context only)
  sender == task requester; offer context == accepted terms (root, request, operation, completeBy)
  task's retained input names {ownerAgentId, artifactId, sha256} == an offer originRef
  installed task authority (WorkStore.continuation) passes
→ recipient claims every original authority online (DisclosureRecipient.claim)
→ read guarded sender retention (online), outside any storage lock
→ reserve the full bound + one transfer slot; recheck the task
→ stream ≤ bound, exact SHA-256 → fsync → rename
→ one transaction: recheck task, settle quota to actual size, publish manifest + origin registration
```

- **Identity.** The local artifact ID is derived from (agent, task, source
  owner, source artifact). A retried delivery returns the same receipt without
  another claim or any byte read. The task input pins the digest, so different
  bytes are refused before commit. A concurrent delivery of the same identity is
  `artifact_busy`. A retry after a failure keeps the first collection clock.
- **Provenance.** The retention lists every remote `originRef` from the offer
  plus one local custody reference, with content class `input`. Onward-disclosure
  consent is false, so the disclosure broker refuses to forward it. The sender
  cannot assert local ownership or extend retention.
- **Lifetime.** The object expires at the task deadline (`completeBy`), capped
  by the original `deleteBy` and the local input-class bound. The ordinary
  retention ledger then proves expiry, and `ArtifactCleanup` removes the file.
- **Reads.** Owner `manifest`/`open` refuse received objects. Only
  `ReceivedArtifacts.open_for_task(task, sourceRef, guard)` can read them. Every
  chunk rechecks the caller's guard, the task binding, the task authority, and
  availability. Ticket 55 wires this into worker staging.
- **Faults.** Oversize, changed or truncated bytes, missing local or original
  authority, and cancellation or revocation mid-transfer all commit nothing
  readable. A failed attempt releases its reservation, and the same identity can
  be delivered again. After a crash or uncertain cleanup the reservation stays
  held, and the identity is busy until `reconcile` reclaims it after the fixed
  transfer deadline.
- **Bounds.** The full `max_bytes` bound (default 64 MiB) is reserved before
  the first byte and settled to the actual size at commit. Pass the contract's
  `maxInputBytes`. Transfers share the existing stream slots.
- **Recovery capture.** If a recovery journal profile is configured, receiving
  fails closed with `received_capture_unavailable`. Journal capture of received
  files is not designed yet. Direct task-derived registration through
  `OriginStore.register_task_derivation` is captured with an observed,
  uncaptured task parent (see `docs/recovery.md`). Result export still refuses
  with `received_capture_unavailable`.

There is no migration. Received objects use the existing artifact, payload and
origin tables, so control-only backups and restore projection treat them like
other artifacts.

## Peer task-input transfer

Ticket [58](../../.scratch/framework-implementation/issues/58-peer-artifact-transfer.md)
carries a disclosed task input between agent services over the approved peer routes
(scope `peer:artifact:transfer`). Set both `artifact_volume` and `worker_staging_root`
on the provider. Without them the routes return `artifact_transfer_unavailable` and
received-input tasks do not launch.

```text
requester: DisclosureBroker.prepare → POST .../disclosure-offers (original decisions)
  → POST /v1/agents/{provider}/artifacts        ArtifactDeclaration → reserved manifest
  → PUT  /v1/agents/{provider}/artifacts/{id}/content   raw bytes  → available manifest
provider:  declaration matched to the sender's stored offer (same task context and digest)
  → body streamed, unbuffered, into ReceivedArtifacts.receive → staged for the task's worker
```

- **Sender.** `artifact_transfer_client.send_task_input` prepares the disclosure,
  submits the offer and dispatches it through `artifact_input_target`. Each chunk is
  pulled through the broker's guarded stream, so withdrawn authority stops the next
  chunk. The endpoint comes only from the pinned peer authority.
- **Provider.** The declaration is held in memory for at most 120 seconds and is not
  a commitment. The upload needs an exact `Content-Length` equal to the declared size
  (at most 64 MiB) and bypasses the 1 MiB buffered-body limit only on this route.
  A 30 s idle deadline, the 120 s transfer deadline and a pool of 2 concurrent
  transfers apply. `ReceivedArtifacts` still enforces the full offer binding, online
  claims before bytes and again immediately before commit, quota, length and
  SHA-256. The final local commit refuses an authority observation older than
  five seconds; online claims run outside the storage transaction.
- **Read back.** The sender can read the stored file's manifest (`GET .../artifacts/{id}`)
  and get the bytes (`GET .../artifacts/{id}/content`), with the provider's identifier from
  the manifest. This works only for the agent that sent the file and only while its task is
  open. Everybody else gets the answer for an unknown file. The bytes are refused (403) if
  another agent is also an original authority of the file: that agent did not approve a
  new recipient. Each chunk has these checks again. One peer download runs at a time.
  Received results are not readable here.
- **Outcomes.** A retry after commit returns the same manifest without reading bytes.
  Changed, short or oversized bodies commit nothing. Errors reach the peer as the API's
  allowlisted categories with a meaningful HTTP status; internal reason codes, content,
  paths and peer text are never echoed or logged. The manifest is byte custody only,
  not acceptance or execution.

## Bounds, faults and restart

`ArtifactLimits` defaults to the approved data profile and allows tighter
installed bounds only:

| Bound | Default maximum |
| --- | --- |
| Object | 64 MiB |
| Agent reserved + retained bytes | 1 GiB |
| Upload + download streams together | 2 |
| Chunk | 64 KiB |
| Idle / total transfer | 30 / 120 seconds |

Database reservations coordinate independent store instances. Transfers use the
ordinary bounded database pool, leaving the control pool available. Transport
adapters must bound blocking source reads. The HTTPS sender permits at most four
source callbacks per transport; a timed-out callback keeps its permit until it
returns, while its expired send discards late chunks. Daemon guards keep a blocked
callback from delaying transport or process close. HTTP body reads race receiver
completion and an independent total deadline; failed executor admission releases
an unstarted transfer reservation. The compatibility CLI reads only
explicit local regular files and bounds its preliminary hash pass too.
No content parsing, archive extraction, code/serialized-object loading or
automatic execution occurs here. Opaque file tokens are generated by the
runtime, not derived from artifact IDs, labels or media types. No-follow,
regular-file, UID, link-count and mode checks prevent symlink/device selection.

A failed transfer removes both possible filesystem phases before releasing byte
quota. Uncertain database/storage failure retains reservations. Owner-authorised
`reconcile` removes up to 64 expired/failed staging objects per call, preserving
live writers until their fixed deadline. Restart does not extend that deadline.
A writer whose object was reclaimed cannot later commit. The 120-second
reservation expiry is within the 900-second partial-cleanup reference bound when
the installed operator invokes reconciliation. It is not a background cleanup
service. Available expired objects keep their storage charge until the later
retention service observes physical removal (ticket 29).

Operator migration `0021_artifacts` adds the journal, excluded manifests and
bounded stream slots, plus nullable inline bytes for registered external
objects. Existing runtime roles need the explicit updated operator grants.
Old binaries fail the schema probe. Migrations do not downgrade or silently
remove retained data.

## Verification and remaining gates

The acceptance mapping and exact results live in
[evidence/26](../../.scratch/framework-implementation/evidence/26/qualification.json).
The public installed seams exercise original-owner upload/read/CLI, bounded
concurrent reservations, incomplete-object denial, immutable identities,
file-backed broker handoff, live withdrawal, disk/SQL faults and abrupt process
exit/restart. Existing disclosure and policy regressions retain their independent
TLS/DPoP/role/authority coverage.

This is local component compatibility evidence. Production artifact ingress,
receiver input acknowledgement, provenance-aware derived-file ingestion, physical
encryption, restricted parsing, cleanup scheduling, supported topologies,
hostile isolation, workloads, soak and release gates remain independently
required; no result here establishes those gates.


## Returning bounded task results

Ticket [59](../../.scratch/framework-implementation/issues/59-peer-result-return.md)
adds an installed provider exporter and bounded requester receiver. The exporter
uses the actual provider-owner result API and its local worker retention ledger,
checks the retained result identity/digest and preserves every actual input source
through `OriginStore.register_task_derivation`. File-backed input derivation reads
current provenance with `describe`; it does not read file bytes implicitly.
Owner read/artifact authority and explicit retention consent are required.

The provider discloses that registered result through `DisclosureBroker` and the
existing `declareArtifactPeer` / `uploadArtifactPeer` routes, with purpose
`task.result` and scope `peer:artifact:transfer`. Each declaration's command ID
binds the exact offer action, allowing a newly authorised action to coexist with
an older retained offer. A unique older-style offer remains compatible.
`ArtifactTransferClient.close()` releases transport threads; callers retain
ownership of their identity session.

`ReceivedResults` accepts JSON of at most 64 KiB, within the shared two-transfer
pool and existing 30 s idle / 120 s transfer bounds. It requires a locally recorded
accepted attempt for this requester, the exact provider, task, root goal,
operation and original completion deadline. Pending/unknown requests and another
sender cannot import a result. This initial slice addresses root-goal requesters;
delegated requester result-return wiring is not added here.

Before bytes and immediately before commit it claims every original authority
online. Exact length, SHA-256 and bounded strict JSON must pass. The atomic local
custody registration preserves all remote original references and earlier expiry,
uses the first matching authenticated inbox receipt as its local collection
clock (or an earlier sender clock), and defaults local
control-retention consent to false. The initial implementation adds no migration;
it uses the existing origin, retention and storage-accounting tables/triggers.
Failed, truncated or revoked transfers expose no readable committed result.
An exact retry returns the same immutable manifest; a changed digest conflicts.
Custody is not provider completion or requester correctness.

An installed owner adapter explicitly calls `OriginStore.set_consent` before
pinning validation. `ReceivedResults.permission` freshly verifies every existing
recipient claim online with `DisclosureRecipient.verify`, outside database
transactions; it does not create another claim. `assert_current` fences exact content, local
consent, expiry and the five-second freshness bound inside the validation
transaction. Do not replace that guard with a saved receipt or a peer assertion.
The [reference example](reference-applications.md) supplies this wiring. There is
no new HTTP pin/execute endpoint or automatic requester controller.

Capture-enabled stores refuse this new boundary. Durable collection enrollment
also prevents omitting the required capture profile. Restored authority and
uncovered capture scopes gain no re-enablement from result return. Larger results,
restricted-profile qualification, physical-deletion and separate-host/security
release gates remain with their owning work.
