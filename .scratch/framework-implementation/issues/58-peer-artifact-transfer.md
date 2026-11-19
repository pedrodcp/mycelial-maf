# 58: Transfer disclosed artifacts between agent services

Type: task
Status: ready-for-agent
Blocked by: 54, 55
Milestone: M5
Execution: Implemented and component-verified on codex/33-reference-applications (draft PR 42); all stated HTTPS and transport-boundary cases have passing latest outcomes.
Updated: 2026-11-19

**What to build:** A requester's service streams a disclosed artifact to the
accepted provider's service over an authenticated peer route, and the provider
service commits it as task-bound received input and stages it for its workers.

## Acceptance criteria

- [x] The approved `declareArtifactPeer` and `uploadArtifactPeer` routes (scope `peer:artifact:transfer`) stream an authenticated, authorised requester's bytes into `ReceivedArtifacts.receive`, bounded by size, transfer slots, idle/total deadlines and a dedicated small concurrency pool, returning the durable-input receipt or fixed value-free errors.
- [x] An installed sender transport delivers `DisclosureStream` chunks through the operator-pinned peer client only; every chunk passes the sender's fresh authority guard, and withdrawal stops the next chunk.
- [x] The service wires `ArtifactStore`, `ReceivedArtifacts` and staged worker input from new optional settings, and fails closed (`artifact_transfer_unavailable`, no received-input launch) when they are unset.
- [x] Retries are idempotent (same receipt after commit), interrupted transfers commit nothing, and acceptance, disclosure, input delivery and execution remain separate facts.
- [x] Verify across two real agent services over HTTPS: normal transfer and execution of both reference handlers; interrupted transfer and retry; oversize, wrong-task, non-requester, unauthenticated and missing-scope denials; mid-stream revocation and cancellation; concurrent duplicate; slow sender; unconfigured service.
- [x] Run formatting, lint, static type, contract and affected behavioural checks; record exact commands/configuration/results; no content, paths or credentials in logs or errors.

## Design basis

- [Proposal](../58-peer-artifact-transfer-proposal.md) (decided 2026-11-19).
- [Artifacts guide](../../../docs/toolchain/artifacts.md), tickets [26](26-bounded-artifact-streaming.md), [54](54-received-artifact-ingress.md), [55](55-worker-artifact-input.md).
- Restricted-profile staging remains [56](56-restricted-artifact-input.md).

## Comments

- 2026-11-19: Created as a ticket 33 blocker by user direction (option B). Ticket 33's criteria 3–5 need artifacts to cross between separately controlled agent services; no transport or service wiring exists. Status needs-info until the proposal's three decisions are made.
- 2026-11-19: User accepted all three recommendations: two-step offer then `PUT` carrying `Mycelial-Offer-Receipt`; scope `peer:artifact:deliver`; 2 concurrent transfers per agent by default. Implementation started.
- 2026-11-19: Correction approved by the user: the v1 API contract already specifies peer artifact transfer (`POST /v1/agents/{agentId}/artifacts`, `PUT .../artifacts/{artifactId}/content`, scope `peer:artifact:transfer`). The new route and scope from the first draft are dropped; the proposal now implements the approved routes.

## Answer

The original snapshot below is historical; the completed continuation follows it.

- **Provider:** `received_transfer.ReceivedTransfers` behind the approved `declareArtifactPeer` / `uploadArtifactPeer` routes; an unbuffered ingress exemption for exactly this `PUT` (exact `Content-Length`, at most 64 MiB); 30 s idle deadline, 2-transfer pool. `worker_staging_root` plus `artifact_volume` wire `ReceivedArtifacts` and staged input into the service.
- **Sender:** `IdentityHttp.upload` (streamed bounded `PUT`, 120 s deadline), `artifact_transfer_client.ArtifactTransferClient`, `artifact_input_target`, `send_task_input`.
- **Verification (local Linux, `MYCELIAL_FIXTURE_AGENT_CPUS=2`, `MYCELIAL_FIXTURE_DATABASE_MEMORY=512m`):** `tests/integration/test_artifact_transfer_postgres.py` 3 passed (295.6 s) across two real services over HTTPS: transfer, commit, exact retry and execution by the installed reference checksum handler; unoffered, undeclared, changed, short, unauthenticated, sender-aborted and idle-stalled uploads commit nothing; unconfigured provider refuses. Unit: `test_received_transfer.py` 11, `test_artifact_transfer_client.py` 4. `tools/check.py`: all static checks pass; pytest 414 passed, 660 opt-in skips, 1 root-container-only failure also present on develop.
- **Not verified over HTTPS:** non-requester sender, missing scope, mid-stream original revocation and task cancellation, concurrent duplicate of a running upload. These are covered at component level (`test_received_artifacts_postgres.py`, `test_artifacts_postgres.py`, `test_received_transfer.py`); criterion 5 stays unticked until they run across services.
- **Fixture note:** PostgreSQL in the fixture was OOM-killed at its 256 MiB cap during multi-service runs; the opt-in override is recorded with these results.

### Completed continuation, 2026-11-19

All stated cases have passing latest outcomes at runtime source `0a81405`, image
`f7c7feb0…`, with the bounded `MYCELIAL_FIXTURE_DATABASE_MIB=512` and
`MYCELIAL_FIXTURE_AGENT_CPUS=2` options after ticket 55.

The final four-case HTTPS input cohort verifies transfer/execution, interruption,
retry, changed/short/oversized input, wrong task/peer/scope, unauthenticated input,
concurrent duplicate, idle sender and unconfigured service. Its ordered race
waits for the actual receiver reservation after the initial claim, then withdraws
the original or cancels the task; neither publishes input. Both exact reference
handlers also execute over HTTPS in the separate three-agent application case.

ASGI/sender regressions cover never-resuming bodies, trickling past the total
deadline, rejected executor admission, bounded blocked callbacks and no late send
or blocked close. Input commit freshly claims originals outside SQL and fences
five-second freshness/current task state. Equal bytes retain distinct declared
source identities.

The affected cohort passes **43/43**, including four HTTPS input cases, 36 input
store cases and three result cases; the separate application case also passes.
Native/default Linux quality each passes **448 / 674 explicit skips**.
[Evidence and commands](../evidence/33/INDEX.md),
[qualification](../evidence/33/qualification.json) and
[review](../reviews/33-code-review.md) retain original failures and boundaries.
Restricted staging 56 and later qualification gates remain separate.
