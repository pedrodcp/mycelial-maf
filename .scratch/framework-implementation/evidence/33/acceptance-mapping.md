# Ticket 33 acceptance contribution mapping

These cases verify the confirmed public SDK/CLI/HTTPS and installed compatibility
seams. No whole cross-cutting acceptance ID, supported deployment, restricted
sandbox, recovery or release gate is declared passed by this table. Final run
outcomes and source bindings are in [INDEX.md](INDEX.md).

| ID | Executable contribution |
| --- | --- |
| A01 | `test_reference_collaboration.py`: real owner SDK reads after service restart; `goal_cli.execute` and `validation_cli.execute` agree with those HTTPS records. `test_reference_probes.py` invokes the synthetic example as an actual CLI subprocess. Native human-login setup is separate. |
| A03 | The same live case discovers exact contracts, observes an explicit decline and bounded fallback, grants the other owner's required approval, reconciles uncertain requests with stable identities and charges three root units for one decline plus two accepted tasks. |
| A08 | `reference_monitor.standing_monitor`: authenticated registered event source, signal-only event, independently registered synthetic health snapshot, duplicate event and periodic check after controller restart; request/revision usage stays cumulative and suspension is durable. |
| A09 | `reference_flow.stream_input` discloses bytes only after acceptance. `return_result` uses provider-owner export and real original-authority offers/claims; both owners' origins survive return and local custody defaults to no control consent. Result faults and PostgreSQL cases deny bad context, wrong sender/scope, pending attempts and withdrawn originals. |
| A10 | Live provider approval is owner-private, revision-bound and consumed once. Requester polling/reconciliation does not grant approval, replace its command or refresh spending/deadlines. |
| A14 | Both installed handlers complete with schema checks; returned data is then bound to the exact Q7 contract, result identity, independent expected output and validator before dispatch. No-validator remains unverified; the finite goal remains blocked until both pinned application checks pass. Receipt, completion, schema, validation and goal outcome stay separate. |
| A16 | Both distinct capabilities run through the same artifact/job/result/validation mechanisms. `test_framework_core_carries_no_reference_application_behaviour` enforces the application/core boundary. |
| A83 | Immutable Q7 identities and fixtures, both unchanged handlers/validators, the three-service/two-owner example, finite/standing goals, command/wait inspection and synthetic incident/inventory probes. |

## Blocker coverage

| Boundary | Tests |
| --- | --- |
| Task constraints reach installed handlers and tighten only | `test_worker_constraints.py`, `test_reference_handlers.py`, both live tasks |
| Ticket 58 authenticated input, retry, interruption, slow sender, unconfigured service | `test_artifact_transfer_postgres.py` |
| Ticket 58 ordered post-claim original revocation, task cancellation, wrong sender/task/scope, concurrent duplicate | `test_artifact_transfer_faults_postgres.py` waits for the actual receiver reservation before withdrawal |
| Never-resuming ASGI body, total deadline under trickle, rejected executor admission cleanup | `test_artifact_upload_bounds.py` uses real transfer/body/executor components with isolated authentication/store boundaries |
| Blocking callback deadline/close, bounded abandoned callbacks and no late sends | `test_artifact_upload_bounds.py` exercises the actual sender transport with an external HTTP test transport |
| Equal bytes do not collapse distinct declared source identities | `test_received_artifacts_postgres.py::test_declared_source_identity_distinguishes_equal_content_artifacts` |
| Ticket 59 future peer clock cannot extend tighter recipient retention, retry/restart receipt stable | `test_received_results_postgres.py::test_result_cannot_extend_local_retention_with_a_future_peer_clock` |
| Ticket 59 pending requests and authority withdrawn after initial claim never publish | `test_received_results_postgres.py::test_unaccepted_or_withdrawn_result_never_becomes_readable` |
| Ticket 59 actual HTTPS return, bad bytes, interrupted and duplicate uploads, withdrawn original, fresh action coexistence | `reference_result_faults.ResultTransferProbe`, called for both actual handler results |
| SDK receipt cannot substitute owner, digest or a later retention deadline | `test_artifact_transfer_client.py` receipt cases; prior-method replay and current focused/full runs |
| Private catalog installation cannot overwrite symlink/hardlink aliases or use a public directory | `test_reference_handlers.py` unsafe-installation regressions |

The Linux matrix is component evidence on the explicit larger fixture limits.
Its shared realm/cluster, trusted-process workers and installed decision wiring
do not substitute for tickets 34–40, restricted artifact ticket 56 or recovery
follow-ups 41–50.
