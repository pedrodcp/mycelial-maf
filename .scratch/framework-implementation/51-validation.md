# Ticket 51 validation record

These results show the locked migration job on one Linux platform with real PostgreSQL. They
do not claim the image rollback drill (ticket 52), administrator recovery (ticket 53) or a
release gate.

## Tested platform

Linux x86-64, Python 3.14.11, PostgreSQL 17.12 with TLS, Keycloak 26.8.4, age 1.3.2.
The new tests ran with the services as host processes.

## Design choices

- **One command.** `database migrate` stays the command, and `database plan` shows the steps.
  There is no second, unchecked way to change a database in use.
- **The stop works for old builds too.** Each service transaction already reads
  `control.alembic_version`. The job locks that table, and stores `closed_for_migration` in it
  between its transactions. A build without this change also refuses that value.
- **The job's record is in its own database schema**, `migration`. The reviewed `control` tables
  and the backup format do not change, so this ticket needs no new schema revision.
- **Old revisions count as `contract`.** They never promised that an older build can continue.
- **The old build makes the backup.** The new build cannot read the old tables for an export.
  It authenticates the signature, digest, owner, schema and age of the backup.

## Criteria and tests

All in `tests/integration/test_schema_migration_postgres.py`, through the installed command
in a process of its own, unless the table says otherwise. `tools/schema_drill.py` adds test-only
revisions after the packaged ones, so that the build acts as a later release.

| Subject | Test |
| --- | --- |
| Expand, backfill and contract in one job; one lock; exact counts; current build changes nothing | `test_the_command_runs_all_phases_and_opens_again` |
| Process killed in a batch: still closed for each build, second job refused, no batch repeated or lost | `test_a_killed_backfill_stays_closed_and_continues_without_a_repeated_batch` |
| Failed last step: closed until a repaired build continues; no second backup | `test_a_failure_after_the_backfill_stays_closed_until_a_repaired_build_continues` |
| Compatible build continues; its login cannot forge that record | `test_expand_only_steps_keep_the_running_build_at_work` |
| Real installed service: ready through expand, blocks a contract step, cannot start after it | `test_an_installed_service_works_through_expand_and_stops_for_contract` |
| Lost usage, settled uncertain action, lost contract identity, unreviewed table, half-ready constraint: all undone | `test_a_step_that_breaks_a_protected_fact_is_undone` |
| Backup missing, changed, too old, of another agent, or made before the stop | `test_only_a_fresh_backup_of_this_stopped_database_permits_a_change` |
| Race with an open service transaction: it finishes first | `test_a_service_transaction_that_started_first_finishes_first` |
| Empty database; service login refused | `test_a_first_migration_needs_no_backup_and_refuses_the_service_login` |
| Downgrade and an older build refused | `test_the_command_runs_all_phases_and_opens_again`, `tests/test_schema_migration.py` |
| Each new revision names its phase; each protected column exists | `tests/test_schema_migration.py` |
| Real old schemas (0003, 0030, 0079, 0102) to the present one | the older upgrade tests below |

## Commands and results

| Command | Result |
| --- | --- |
| `pytest tests/integration/test_schema_migration_postgres.py` (host processes) | 13 passed |
| `pytest tests/integration/test_upgrade_settlement_postgres.py tests/integration/test_recovery_relay_reclaim_postgres.py` (containers) | 23 passed |
| Upgrade tests of `test_live_authority.py`, `test_retention_sql_cleanup_postgres.py`, `test_network_retention_postgres.py`, `test_recovery_session_schema_postgres.py` (host processes) | passed |
| `pytest tests/integration/test_services_postgres.py` (containers) | 7 passed, 1 failed: `test_hardened_tls_service_and_diagnostics_sdk_cli` cannot run on this cloud machine; it runs in the pull request |
| `tools/check.py` | 1463 passed, 1106 skipped (they need real services or another user) |

`test_network_retention_postgres.py` now runs the steps of schema 0030 without the job. That
database has a service identity, and no present build can make a backup of schema 0030.

## Limits

- No packaged revision uses `expand` or `backfill` yet. Only the drill revisions prove them.
- A loss of power during a job is not tested; PostgreSQL's durable commit is the assumption.
- The digests find mistakes, not a hostile operator with the migrator login.

## Acceptance

A82 only, and only its migration slice: locked forward steps, checked backup, kept usage,
uncertainty and contract identities, and refused downgrade.
