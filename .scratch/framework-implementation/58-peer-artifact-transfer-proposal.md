# Proposal: peer artifact transfer between agent services (ticket 33 blocker)

Status: decided by the user on 2026-11-19, then corrected the same day to use the routes and scope already in the approved v1 API contract: offer through `disclosure-offers`, then `declareArtifactPeer` and `uploadArtifactPeer` with `peer:artifact:transfer`; default 2 concurrent transfers per agent. Tracked by [58](issues/58-peer-artifact-transfer.md).

## Problem

Ticket 33's criteria 3–5 need a requester's artifact to reach a provider running
in a separate agent service, then be executed and validated. Both ends exist, but
nothing connects them:

- **Sender:** `DisclosureBroker` hands bytes to an installed
  `DisclosureTarget.deliver(offer, stream)`. The stream rechecks every original
  authority, membership, policy, consent, context and deadline on each read
  ([artifacts guide](../../docs/toolchain/artifacts.md#disclosure)).
- **Provider:** `ReceivedArtifacts.receive(offer, stream, max_bytes=...)` verifies
  the offer against the accepted task, claims every original authority online,
  streams to an exact length and SHA-256, and commits a task-bound received object
  (ticket 54). Workers then read it through staged input (ticket 55).

The gaps:

1. **No network transport.** There are deliberately no public artifact HTTP routes.
   `DisclosureTarget` and `ReceivedArtifacts` are only joined by in-process test or
   operator code. Disclosure offers carry JSON only.
2. **No service wiring.** `server.py` builds `WorkerStore` without `received` or
   `staging_root`, so a running provider cannot stage received input even if bytes
   arrived. The requester's service has no installed `DisclosureTarget` either.

## Proposed design

### 1. Provider routes (already in the approved v1 API contract)

Implement the existing `declareArtifactPeer` and `uploadArtifactPeer` operations
(`docs/contracts/v1/api-routes.json`), scope `peer:artifact:transfer`, for received
task inputs:

- `POST /v1/agents/{agentId}/artifacts` with an `ArtifactDeclaration`: the task
  `context`, `artifactId` (the requester's source artifact), `sizeBytes`,
  `contentSha256`, `mediaType` and the sender's `retention` binding. The provider
  authenticates the peer (mTLS-bound token, DPoP, current membership), finds the
  sender's stored `DisclosureOffer` for that task context and digest (submitted
  earlier through `POST .../disclosure-offers`), and returns a `reserved`
  `ArtifactManifest`. A declaration is held in memory for at most 120 seconds; it
  is not a commitment and a lost declaration is simply re-sent.
- `PUT /v1/agents/{agentId}/artifacts/{artifactId}/content` with the raw bytes. The
  body is streamed in fixed chunks straight into
  `ReceivedArtifacts.receive(offer, stream, max_bytes=...)`, never buffered whole,
  and the response is the received object's `available` `ArtifactManifest`.
  `ReceivedArtifacts` still enforces sender == requester, the full offer binding,
  online original-authority claims, exact length and SHA-256, quota and the 120 s
  total deadline. The route adds a 30 s idle deadline, early refusal of a
  `Content-Length` above the declared size, and a dedicated pool of 2 concurrent
  transfers per agent (`busy` beyond it).
- Errors are fixed and value-free; no content, path or diagnostic is echoed or
  logged. A retry after commit returns the same manifest without reading bytes; an
  interrupted transfer commits nothing.

### 2. Sender transport

An `HttpDisclosureTarget` implementing `DisclosureTarget.deliver`:

- uses only the operator-pinned peer client for the recipient (TLS trust, DPoP key,
  base URL from the directory entry already used for work requests); nothing in the
  offer or peer input selects an endpoint;
- streams `DisclosureStream.read()` chunks, so every chunk passes the sender's fresh
  authority guard before it leaves; withdrawal stops the next chunk;
- records the provider's receipt as byte custody only, never acceptance, execution or
  deletion (unchanged sender semantics).

### 3. Service wiring

New optional `ServiceSettings` fields:

- `artifact_volume`: the private agent volume for `ArtifactStore` (mode 0700, runtime
  UID, the existing `PrivateVolume` checks);
- `worker_staging_root`: the private local staging directory for ticket 55.

With both set, the server installs `ArtifactStore`, `ReceivedArtifacts` (with the
existing claims and `WorkStore.continuation` task authority), passes them to
`WorkerStore`, exposes the provider route, and installs `HttpDisclosureTarget` for
the requester's `DisclosureBroker`. With either unset, behaviour is exactly as today:
the route returns `artifact_transfer_unavailable` and received-input tasks do not
launch. The restricted profile stays refused until ticket 56.

### 4. Requester flow

After the provider accepts a task whose input names a file artifact, the requester's
existing disclosure decision for that recipient dispatches through the installed
target. Acceptance, disclosure and input delivery stay separate facts; nothing here
marks a task ready except the provider's own committed receipt.

## Security notes

- New network boundary: authenticated, authorised per task, bounded in size, time and
  concurrency, streaming only, no peer-selected destinations, no content in logs.
- No new trust: original-authority claims, consent and retention still come from
  ticket 26/54 checks; the route only carries bytes to them.
- Denial-of-service: dedicated small transfer pool, idle/total deadlines, early
  `Content-Length` refusal, existing quota reservation.

## Verification plan

Two real agent services over HTTPS with the existing identity fixture:

- normal transfer, staging and execution of both reference handlers;
- interrupted transfer then retry (same receipt, one object), retry after commit;
- oversize body, wrong task, non-requester peer, unauthenticated, missing scope;
- authority revoked and cancellation committed mid-stream (nothing committed);
- concurrent duplicate delivery (`busy`), slow sender (idle deadline);
- service with transfer not configured fails closed.

## Decisions

1. **Offer then declaration then bytes**, using the approved routes (corrected from a
   new `PUT .../tasks/{taskId}/inputs/{artifactId}` route, which would have duplicated
   the approved contract).
2. **Scope:** the approved `peer:artifact:transfer` (corrected from a new
   `peer:artifact:deliver`).
3. **Transfer concurrency:** 2 per agent by default.
