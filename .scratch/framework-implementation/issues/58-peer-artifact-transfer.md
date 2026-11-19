# 58: Transfer disclosed artifacts between agent services

Type: task
Status: ready-for-agent
Blocked by: 54, 55
Milestone: M5
Execution: In implementation on codex/33-reference-applications.
Updated: 2026-11-19

**What to build:** A requester's service streams a disclosed artifact to the
accepted provider's service over an authenticated peer route, and the provider
service commits it as task-bound received input and stages it for its workers.

## Acceptance criteria

- [ ] The approved `declareArtifactPeer` and `uploadArtifactPeer` routes (scope `peer:artifact:transfer`) stream an authenticated, authorised requester's bytes into `ReceivedArtifacts.receive`, bounded by size, transfer slots, idle/total deadlines and a dedicated small concurrency pool, returning the durable-input receipt or fixed value-free errors.
- [ ] An installed sender transport delivers `DisclosureStream` chunks through the operator-pinned peer client only; every chunk passes the sender's fresh authority guard, and withdrawal stops the next chunk.
- [ ] The service wires `ArtifactStore`, `ReceivedArtifacts` and staged worker input from new optional settings, and fails closed (`artifact_transfer_unavailable`, no received-input launch) when they are unset.
- [ ] Retries are idempotent (same receipt after commit), interrupted transfers commit nothing, and acceptance, disclosure, input delivery and execution remain separate facts.
- [ ] Verify across two real agent services over HTTPS: normal transfer and execution of both reference handlers; interrupted transfer and retry; oversize, wrong-task, non-requester, unauthenticated and missing-scope denials; mid-stream revocation and cancellation; concurrent duplicate; slow sender; unconfigured service.
- [ ] Run formatting, lint, static type, contract and affected behavioural checks; record exact commands/configuration/results; no content, paths or credentials in logs or errors.

## Design basis

- [Proposal](../58-peer-artifact-transfer-proposal.md) (decided 2026-11-19).
- [Artifacts guide](../../../docs/toolchain/artifacts.md), tickets [26](26-bounded-artifact-streaming.md), [54](54-received-artifact-ingress.md), [55](55-worker-artifact-input.md).
- Restricted-profile staging remains [56](56-restricted-artifact-input.md).

## Comments

- 2026-11-19: Created as a ticket 33 blocker by user direction (option B). Ticket 33's criteria 3–5 need artifacts to cross between separately controlled agent services; no transport or service wiring exists. Status needs-info until the proposal's three decisions are made.
- 2026-11-19: User accepted all three recommendations: two-step offer then `PUT` carrying `Mycelial-Offer-Receipt`; scope `peer:artifact:deliver`; 2 concurrent transfers per agent by default. Implementation started.
- 2026-11-19: Correction approved by the user: the v1 API contract already specifies peer artifact transfer (`POST /v1/agents/{agentId}/artifacts`, `PUT .../artifacts/{artifactId}/content`, scope `peer:artifact:transfer`). The new route and scope from the first draft are dropped; the proposal now implements the approved routes.
