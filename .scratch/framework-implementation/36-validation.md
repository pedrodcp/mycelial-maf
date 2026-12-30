# Ticket 36 validation record

These results show the tested faults on one Linux platform. They do not show that no other fault
exists. No seeded fault lost accepted work or repeated an effect. The full run of all real tests
found one fault in the product, which is repaired here.

## Tested platform

Linux x86-64, Python 3.14.11, PostgreSQL 17.12, Keycloak 26.8.4 with TLS, all in containers.

## Seeded faults

Before this ticket, each fault had its own test at one place. The new tests mix the faults with
real work. A seed gives the same faults in the same order again.

`tools/commit_fault_fixture.py` breaks one chosen commit. `drop` closes the connection inside the
commit, so nothing is stored. `hold` delays the commit while the test kills the service. The
commit then succeeds, but nobody gets its answer.

| Test | Faults | Checks |
| --- | --- | --- |
| `test_seeded_faults_postgres.py`, 3 seeds | 10 commits of two agents, each with `drop` and `hold`, from the request unit to the worker's result. Each seed also kills the database server after a receipt, before the answer | Same receipt and same task after each fault. One unit for each request. One job for each task. A separate ledger counts the real worker runs: never two. An unknown run stays unknown and keeps its place |
| `test_seeded_effects_postgres.py`, 2 seeds | 6 commits of an approved outside action, and none, each with a normal, a lost and a failed answer of the outside service; one or three callers at the same time | One grant gives one effect in the outside ledger. The grant stays spent. A lost receipt shows `uncertain`, and nothing is sent again |
| `test_standing_allocations.py`, 2 seeds | Requests, the same request sent again, owner increases, renewals, suspend and resume at the same time | Used units equal the stored units and never pass the limit. No owner increase is lost. One interval renews one time |

## Criteria and tests

| Criterion | Tests |
| --- | --- |
| Faults around inbox, outbox, acceptance, units, approval, action and result | The seeded tests above; `test_delivery_postgres.py`, `test_work_postgres.py`, `test_approvals_postgres.py`, `test_broker_postgres.py`, `test_workers_postgres.py`, `test_recovery_accounting_faults_postgres.py`, `test_recovery_allocation_faults_postgres.py` |
| Runtime and supervisor loss | `test_runtime_loss_retains_interrupted_work_without_relaunch`; `test_restricted_workers.py`: `test_launcher_restart_blocks_uncertain_launch_and_never_repeats_job`, `test_deadline_stops_worker_after_runtime_disconnect` |
| No database notification | `test_processing_rollback_and_notification_free_recovery` |
| Last unit, renewal, increase | `test_final_request_unit_race_and_retransmission_do_not_refund_or_repurpose`, `test_online_parent_inherits_bounds_and_descendants_race_for_last_unit`, `test_standing_goals_postgres.py`, `test_standing_allocations.py` |
| Queue admission, start, pause and cancel; old coordinators | `test_scheduling_postgres.py`, `test_concurrent_admission_counts_input_waits_against_pending_capacity`, `test_fenced_processing_commits_inbox_and_outbox_once`, `test_session_replacement_and_duplicate_launch_are_fenced` |
| Acceptance, withdrawal and deadlines | `test_delegation_postgres.py`, `test_cancellation_postgres.py`, `test_input_has_separate_disclosure_and_deadline_without_resetting_accepted_work` |
| Goal results while tasks run | `test_goal_outcomes_postgres.py`, `test_goal_controls_work.py` |
| Checkpoints and unknown outside answers | `test_recovery_postgres.py`, `test_seeded_effects_postgres.py` |
| Full storage and queues, for each caller and for all | `test_quota_race_disk_thresholds_and_reserved_control`, `test_simultaneous_receipt_and_last_publisher_slot_are_atomic`, `test_existing_control_mutation_survives_ordinary_exhaustion`, `test_revocation_keeps_reserved_safety_capacity_under_pressure`, `test_artifacts_postgres.py` |
| Shared handler upgrade and revocation | `test_upgrade_settlement_postgres.py`, `test_live_authority.py`, `test_policy_postgres.py` |
| Failed migration and rollback | `test_schema_migration_postgres.py`, `test_image_rollback_postgres.py` |
| Changed, old or incomplete backup | `test_backup_crypto_cli.py`, `test_quarantine_restore_postgres.py`, `test_restore_disk_loss.py`, `test_restore_reconciliation_postgres.py`, `test_restore_gate_postgres.py`, `test_restore_new_work_postgres.py` |

Limits: the full-queue and full-disk tests set the stored counters and the reported disk level.
They do not fill a real disk. `test_disk_full_and_rename_crash_never_acknowledge` and
`test_disk_full_during_write_releases_failed_reservation` do the same for files.

## Recovery gates

`test_restore_disk_loss.py` destroys the database volume and restores a signed backup.

| Gate | Limit | Measured on this container |
| --- | --- | --- |
| Lost control data | 1 hour | 2.3 seconds; the test makes its backup just before the loss |
| Time until the restored control data is readable | 1 hour | 11.3 seconds |

The database is small, and the reference computer of ticket 38 is not used. In normal use the
lost time is at most the age of the last hourly backup.

## Fault found by the full run

A planned stop and a restore compare the stopped source with its baseline. The database view of
sign-in proofs leaves out a proof when its short time ends, also when nothing runs. If one proof
ended between two steps, the step refused with `epoch_source_changed`, and the operator had to
make a new baseline. Nothing was lost and nothing was permitted by mistake.

The comparison now accepts an absent proof only when the time of that proof has ended. Each other
difference is still refused. `test_unchanged_source.py` checks each case, and
`test_recovery_epoch_postgres.py` lets a proof end between the steps: it fails with the old code
and passes with the new code.

The full run also showed three old expectations in `test_restore_replay_oracle_postgres.py`. Since
ticket 50, a restore counts the size of the copied sign-in proofs. The test now requires exactly
that size.

## Commands and results

| Command | Result |
| --- | --- |
| `pytest tests/integration/test_seeded_faults_postgres.py` | 3 seeds passed, one at a time, about 4.5 minutes each |
| `pytest tests/integration/test_seeded_effects_postgres.py` | 2 passed in 126 seconds |
| `pytest tests/integration/test_standing_allocations.py` | 3 passed in 93 seconds |
| `pytest tests/integration/test_restore_disk_loss.py` | 1 passed in 19 seconds |
| `pytest tests/integration/test_recovery_epoch_postgres.py` | 2 passed in 94 seconds |
| `pytest tests/integration/test_restore_replay_oracle_postgres.py` | 5 passed in 478 seconds |
| `pytest tests/integration/test_restore_new_work_postgres.py -k rebuilt_provider` | 1 passed in 395 seconds |
| [Full run 52732219442](https://github.com/pedrodcp/mycelial-maf/actions/runs/52732219442) of all real tests, commit 5c1dbee | 14 of 16 groups passed. 1000 tests passed, 4 failed, 8 skipped |

The 4 failed tests are the ones of the section above. They pass on the container after the
repair. The full run was not repeated with the repair, or with the changes of tickets 53 and 56.

The new files use the switch `MYCELIAL_SEEDED_FAULT_INTEGRATION=1`. The first run of seed 1 failed
because the test did not expect that the deadline ends a task whose run is unknown. MAF was
correct: the task became `expired`, and the run stayed `unknown`.

## Acceptance

| IDs | Evidence of this ticket |
| --- | --- |
| A04, A06, A13, A55, A78 | `test_seeded_faults_postgres.py`, `test_seeded_effects_postgres.py`, `test_workers_postgres.py`, `test_services_postgres.py` |
| A07, A28, A33, A34, A35, A50, A51, A54 | `test_cancellation_postgres.py`, `test_delegation_postgres.py`, `test_goal_outcomes_postgres.py`, `test_goal_controls_work.py` |
| A21, A22 | `test_delivery_postgres.py`, `test_reassessment_postgres.py`, `test_planning_postgres.py` |
| A29, A46, A47, A48, A56, A67 | `test_goals_postgres.py`, `test_delegation_postgres.py`, `test_recovery_postgres.py`, the seeded tests |
| A31, A69 | `test_standing_goals_postgres.py`, `test_standing_allocations.py` |
| A36, A42, A43, A44 | `test_work_postgres.py`, `test_cancellation_postgres.py` |
| A57, A68, A70 | `test_scheduling_postgres.py`, `test_scheduling.py` |
| A77, A82 | `test_backup_crypto_cli.py`, `test_restore_disk_loss.py`, `test_restore_new_work_postgres.py`, `test_schema_migration_postgres.py`, `test_image_rollback_postgres.py`, `test_upgrade_settlement_postgres.py` |

This is one slice of each ID. The other tickets of each ID in the map keep their own evidence.
