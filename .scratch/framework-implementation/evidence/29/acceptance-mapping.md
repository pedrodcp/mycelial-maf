# Ticket 29 partial acceptance mapping

Status: `needs-info`. The ticket remains incomplete. This records implemented
non-destructive boundaries and the tests intended to qualify them, not a passing
physical-cleanup or release gate. The final installed native/Linux commands, artifact bindings, selected component
outcomes and explicit skips are recorded in [commands](commands.md) and
[qualification](qualification.json).

The user confirmed installed durable compatibility and owner API/SDK/CLI test
seams, selected finite non-sensitive signals with separately authorised content
references, and required registered references plus quarantine for unbound legacy
values. No adapter may invent missing original-owner expiry or start a new
collection clock during migration, retry or reassessment.

## Ticket acceptance criteria

| Criterion | Implemented partial boundary and test seam | Remaining requirement |
| --- | --- | --- |
| Separate input/result, knowledge and history lifetimes; earliest inherited original-owner expiry | `ServiceSettings` and `retention_policy.py` supply separate periods. `OriginStore`, `ArtifactStore`, the immutable retention ledger, `KnowledgeStore`, task/worker/checkpoint guards and performance inspection use first collection/receipt/creation and current stricter local bounds. Registered broker/planner inputs and derived outputs retain real source identities. Public store regressions are in `test_retention_postgres.py`, `test_work_retention_postgres.py`, and the knowledge/performance/validation integration cohorts. | End-to-end enforcement includes physical payload and settled-history removal, safe quota handling and complete supported-runtime integration. Those removal operations are absent. |
| Deny expired fresh access/use during work; invalidate missing evidence; complete local cleanup or report failure within the reachable-local bound | Registered-content and worker/session guards deny expired input, broker response, result, checkpoint and dependency use. Missing/unsupported legacy provenance is quarantined. Maintenance records bounded observations and owner-visible `cleanup_approval_required`/failure state; a durable maintenance cursor and owner preview pagination avoid starving later candidates. | No cleanup is executed. The 15-minute removal/failure gate, destructive race/fault/restart behavior and reachable-volume operation remain unqualified. |
| Retained late/expired-task results remain authorised and labelled; missing payload cannot fabricate non-acceptance or reopen pursuit | Result retention has an independent durable creation record, original task/source limits and registered output source IDs. Task lifecycle, result reference, dispatch/attempt identities, usage and stopping observations remain separate. Missing private validation journals do not erase their control identity; broker receipts/claims remain inspectable after parameter expiry. Worker/validation/broker regressions exercise these boundaries. | Actual deletion must be exercised against accepted/terminal/uncertain work, including late results and payload loss, while preserving all replay/accounting/stopping controls. |
| Remove raw values, private errors/evidence and partial artifacts while preserving minimal safety/history markers | The non-destructive slice separates immutable retention and quarantine metadata from raw payloads and exposes the exact proposed candidates. Existing raw values are not claimed to be erased. | **Not implemented:** SQL removal/column clearing, private-volume unlink, partial artifact cleanup, durable quota release, bounded cleanup retries and their fault/restart proofs. |
| Distinguish local, backup and remote cleanup outcomes; expose failures/unavailable evidence | Owner `DeletionReport` observations report local `present` or `failed`, backup state `unknown`, and recorded remote-copy state `not_sent` or `unconfirmed`. Status always reports `requiresApproval=true` and `cleaned=0`. No observation asserts verified physical or external erasure. | Verify truthful transitions after actual local removal, backup-copy retention/deletion evidence, remote assertions, unavailable evidence and persistent cleanup failures. Backup/restore functionality also has its own tickets. |
| Verify public/installed seams, meaningful denial/race/fault/restart behavior | Tests cover actual registered identities/bytes, source expiry, tightened local policy, source substitution, first clocks, result restart/history, checkpoint continuation denial, owner authorisation, authenticated preview cursors, quarantine, and preserved broker receipt/claim after an expired HTTPS input. Stable finite fixture values are registered outside locked callbacks. | Completed selected component outcomes are recorded separately. Destructive cleanup, quota, filesystem durability, storage-full/partial-failure recovery and all supported topology/security/workload gates remain open. |
| Formatting, lint, types, contracts and exact command/evidence record | Source/test changes include focused regressions, strict interfaces, schema/migration changes and committed validation runners. The independent partial-scope review is recorded separately. | Recorded source-specific command outcomes and explicit skips establish the partial checks only; physical cleanup remains unimplemented and unqualified. |

## Acceptance ID contributions

| ID | Partial contribution | Gate not established |
| --- | --- | --- |
| A19 | Separate content clocks and access/use restrictions; receiver policy and registered lineage can only shorten the agreed source bound. | Complete retention enforcement includes actual removal of payload, knowledge and permitted settled history. |
| A71 | Observation freshness remains distinct from retention. A shortened knowledge period denies an observation independently of its still-retained input source; registered facts preserve provenance and stable evidence identities. | Physical observation/value cleanup and integrated contradictory/missing/expired evidence behavior across all consumers. |
| A76 | Shared/derived bounds are rechecked during running work and before result/checkpoint/dependency use; terminal task/intent identities are retained. | Actual deleted-content behavior, late-result/deletion races and retained safety markers after destructive cleanup and restart. |
| A77 | Raw values are not copied into the new minimal control ledger or owner previews. Quarantine and reports retain uncertainty and never claim proved remote erasure. | Control-only backup export, authorised backup deletion, stale/missing-ledger restore and physical-cleanup evidence remain separate incomplete work. |

## Source and test seams

- Registered local values and files: `origins.py`, `artifacts.py`,
  `retention_policy.py`, `retention_ledger.py`; durable installed owner ingestion
  and guarded read/stream seams in `test_retention_postgres.py`.
- Actual task inputs/results/checkpoints: `work.py`, `workers.py`, `recovery.py`;
  `test_work_retention_postgres.py` and the existing worker/recovery cohorts.
  Registered worker references must match accepted bytes, original lineage and
  consent; no worker JSON is automatically registered under owner credentials.
- Broker/planner/goal evidence: `registered_bindings.py`, `broker.py`,
  `planning.py`, `goal_outcomes.py`; broker/planning/outcome integration tests
  require real registered input/evidence and reject unbound or unrelated refs.
- Knowledge, validation and history: `knowledge.py`, `validation.py`,
  `performance.py`; respective integration tests cover the independent knowledge
  period, shorter source policy, missing private journals and history cutoffs.
- Owner inspection: `retention.py`, `retention_client.py`, `retention_cli.py`,
  HTTP/server wiring and `test_retention_cleanup_postgres.py`. Read-only routes
  are `GET /v1/owner/agents/{agentId}/retention`, `/retention/preview`,
  `/deletions`, and `/deletions/{reportId}`. Cursors remain principal/agent/query
  bound and grant no authority. Maintenance observes metadata only.

## Blocking authorisation and remaining evidence

Automatic approval review rejected both the broad runtime DELETE-grant batch and
then authoring the safer fixed expiry-only deletion functions. Both were rejected
before execution. No destructive batch, new broad DELETE grant or indirect
workaround was applied. User approval is required for the precise, reviewable
storage/column/file scope in
[the cleanup approval record](../../follow-ups/29-cleanup-approval.md).

After that approval, implement the fixed bounded operations and validate expiry,
logical/physical deletion distinctions, durable file removal before quota release,
concurrent readers/writers, storage/engine outages, partial commit/unlink failure,
restart and failure escalation. Local, backup and remote states must remain
independent, with unknown evidence explicit. Preserve original IDs/digests,
allocation consumption, dispatch claims, generations, stopping evidence and
uncertain reservations. None of these remaining checks is represented as passed.

See [ticket 29](../../issues/29-retention-and-cleanup.md) and
[the partial code review](../../reviews/29-code-review.md).
