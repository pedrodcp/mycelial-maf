# Proposal: peer artifact transfer between agent services (ticket 33 blocker)

Status: decided by the user on 2026-11-19: two-step offer then `PUT` with `Mycelial-Offer-Receipt`; new scope `peer:artifact:deliver`; default 2 concurrent transfers per agent. Tracked by [58](issues/58-peer-artifact-transfer.md).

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

### 1. Provider route

`PUT /v1/agents/{agentId}/tasks/{taskId}/inputs/{artifactId}`, body
`application/octet-stream`.

- **Authentication:** the existing peer identity check (mTLS-bound access token plus
  DPoP, current membership), with a new scope `peer:artifact:deliver`. The
  authenticated peer must be the task's requester; `ReceivedArtifacts` already
  enforces sender == requester and the full offer binding.
- **Offer:** see decision 1. The offer is the existing signed `DisclosureOffer`
  record. It carries no URL, path or endpoint.
- **Streaming:** the body is read in fixed chunks straight into
  `ReceivedArtifacts.receive`; it is never buffered whole. The existing receive
  bounds apply: the task's input bound (≤ 64 MiB, tightened by contract and request
  `maxInputBytes`), the shared transfer slots, and the 30 s idle / 120 s total
  deadlines. A declared `Content-Length` above the bound is refused before reading.
- **Ingress limits:** a dedicated small pool (default 2 concurrent transfers per
  agent) so slow uploads cannot exhaust ordinary request capacity; per-principal
  rate limits as for other peer routes.
- **Responses:** the durable-input receipt on commit; fixed, value-free error codes
  otherwise (`received_input_unbound`, `artifact_digest_mismatch`,
  `artifact_input_too_large`, `busy`, ...). No content, path or diagnostic is echoed
  or logged.
- **Retry:** delivery identity is derived from (agent, task, source owner, source
  artifact), so a retried transfer after commit returns the same receipt without
  reading bytes. A transfer interrupted mid-stream commits nothing and keeps the
  existing reservation/reconcile behaviour.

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

## Decisions needed

1. **How the offer travels with the bytes.**
   - **(a) Two-step (recommended).** The sender submits the offer through the existing
     `POST .../disclosure-offers` route, which stores it and returns its receipt ID; the
     `PUT` carries that ID in a `Mycelial-Offer-Receipt` header. Reuses the existing
     offer validation and keeps the byte route raw.
   - (b) One request: a bounded framed body whose first frame is the canonical offer
     JSON, then raw bytes. One round trip, but a new framing format on a public route.
2. **Scope name:** `peer:artifact:deliver` (recommended) or reuse
   `peer:disclosure:request`.
3. **Default transfer concurrency:** 2 per agent (recommended).
