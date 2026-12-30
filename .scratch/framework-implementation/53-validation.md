# Ticket 53 validation record

These results show the offline recovery of the only network administrator on one Linux host.
They do not claim the recovery of an issuer, the restore of a lost network or a release gate.

## Tested platform

Linux x86-64, Python 3.14.11, PostgreSQL 17.12 with TLS, Keycloak 26.8.4, Docker. The network
ran from the image of `deploy/Dockerfile.service`. Both persons used a real password and a
real time-based second factor.

## Design choices

- **The disabled administrator is the fence.** The service already refuses to start without one
  enabled administrator. So the fence stays after a crash, also for a build without this change.
- **Two short transactions, one lock.** The sign-in of a person can take minutes. No transaction
  is open in that time. The lock is the same as for a schema migration.
- **Operator identity.** The migrator login and the settings file prove the operator, as for the
  other offline tasks. The history stores the name of the database login.
- **The new person signs in in the command.** Only the issuer in the settings of the network is
  trusted. The command needs the second factor, checked in the last five minutes.
- **No way back.** Each principal and subject that the network knows is refused.
- **The authority revision is the last number of an append-only history.** A backup carries it.
  Schema 0107 adds only this table, so it is an `expand` step.

## Criteria and tests

`tests/integration/test_administrator_recovery_postgres.py` does all steps on one network,
through the installed command, the HTTP control address and the real sign-in pages.

| Case | Result |
| --- | --- |
| The service still works | Refused with `administrator_service_connected`; nothing changed |
| Wrong lost administrator, known subject, known principal, missing scope | Refused; nothing changed |
| Second operator during the sign-in | Refused with `migration_in_progress` |
| Process killed during the sign-in | Revision 2, state `fenced`; the network ends by itself at each start |
| The old administrator signs in for the new person | Refused; still fenced |
| No browser | Refused; still fenced |
| The new person signs in | Revision 3, state `active`; two history rows of one recovery |
| The first command again; the old administrator as "new" person | Refused |
| Old session after two restarts, which the issuer still renews | Each read, each new command and an exact repeat of an accepted command are refused |
| Old membership decision with an old revision, from the new administrator | Refused with 409; the membership stays as it was |
| Old and new administrator send a command at the same time | Only the new one changes the member |
| Count of enabled administrators | Exactly one: the new person |
| Change, delete or empty the history with the migrator login | Refused by the database |

## Commands and results

| Command | Result |
| --- | --- |
| `MYCELIAL_DIRECTORY_INTEGRATION=1 pytest tests/integration/test_administrator_recovery_postgres.py` | 1 passed in 87 s |
| `test_network_backup_export_postgres.py` | 8 passed |
| `test_control_backup_export_postgres.py`, `test_backup_creation_postgres.py`, `test_quarantine_restore_postgres.py`, `test_restore_gate_postgres.py`, `test_recovery_session_schema_postgres.py` | 34 passed |
| `test_schema_migration_postgres.py`, `test_restore_disk_loss.py` | 14 passed |
| `test_restore_epoch_postgres.py`, `test_recovery_baseline_postgres.py`, `test_recovery_epoch_postgres.py` | 7 passed |
| `test_network_directory.py`, `test_image_rollback_postgres.py` | 7 passed |
| `test_restore_new_work_postgres.py` (each case alone) | 2 passed |
| `tools/check.py` | 1466 passed, 1109 skipped (they need real services or another user) |

The older tests found two gaps of the first version of this change: the backup had no view of
the new table, and the signed summary of a planned stop had no place for one more table. Both
are repaired, and a new test compares that limit with the list of tables.

## Limits

- An archive from before the recovery still names the old administrator. A restored network
  stays closed, so that archive gives no authority; the guide tells the operator to make a new one.
- The issuer is the work of its operator: accounts, second factors and sessions.
- The command keeps all memberships. A person must review the decisions of a stolen access.
- An attacker with the migrator login controls the database. This command does not protect from that.

## Acceptance

A61: only the denial of old sessions, old decisions and concurrent changes for the network
administrator. A82: only the slice of the administrator recovery. Neither whole ID is passed.
