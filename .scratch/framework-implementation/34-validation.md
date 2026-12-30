# Ticket 34 validation record

## Restricted workers on Linux x86-64

The [restricted workers workflow](../../.github/workflows/restricted-workers.yml) ran on a
standard GitHub `ubuntu-24.04` machine on 2026-12-28, at commit `8b7daa5`.

| Item | Tested value |
| --- | --- |
| System | Ubuntu 24.04.5, Linux 7.0.0-1018-aws x86-64, systemd 255 |
| Machine | 4 processors, 16 GB of memory |
| Engine | Rootless Docker 29.10.2, cgroup v2, systemd driver, seccomp, no warnings |
| Python | 3.14.11 |
| Services | PostgreSQL 17.12 and Keycloak 26.8.4, from `docs/toolchain/images.lock.json` |

`test_restricted_workers.py` and `test_restricted_workers_postgres.py`: 39 passed, none
skipped, in 225 seconds. The second file is the owner flow through the public API with real
PostgreSQL and Keycloak.

The first full run had 38 passed and 1 failed. The stop test asked for a stop one second
after the call. On this machine the worker had not started yet, so the launcher correctly
closed the launch and reported `not_started`. The test now counts from the worker's start.

This contributes to the restricted part of criterion 1 and to criterion 4. It does not
measure capacity.

## Complete real-service suite on Linux x86-64

The [service qualification workflow](../../.github/workflows/service-qualification.yml) runs
every real-service test file in 16 groups on standard GitHub `ubuntu-24.04` machines, in the
trusted-process profile. The machine, Python and services are the same as above, with Docker 28.

| Run | Commit | Passed | Failed | Result |
| --- | --- | --- | --- | --- |
| 5 | `0387ce9` | 899 | 23 | 9 groups complete; repairs in the next commit |
| 6 | `6e41925` | 903 | 19 | 13 groups complete |
| 52464670852 | `5b0c636` | 902 | 20 | 11 groups complete; see below |
| 52486959298 | `3edd8ed` | 907 | 19 | 12 groups complete; see below |
| 52525419973 | `590bbbe` | 928 | 3 | 14 groups complete; see below |
| 52539677936 | `f7da640` | 929 | 2 | 14 groups complete; see below |
| 52556303862 | `9269872` | 933 | 0 | All 16 groups complete |

The earlier runs found tests that no longer agreed with the product, because no required
check ran them. They are repaired, and none is removed. The runs also found product faults:

- An upload used only the first address of the receiver. It now tries each address before the
  first byte.
- A request whose approval ended at the same moment was called `declined`. It is now `expired`.

A group takes 14 to 82 minutes, because the free machines differ in speed.

Known limits of this evidence:

- `test_broker_postgres.py` had 16 failures until PR 100. Run 52525419973 is the first without them.
- Run 6 had three other failures, each in a test that passed in another run. The probable cause
  is the speed of the free machines; it is not proven. PR 93 repairs
  `test_reconciled_stop_preserves_original_job_and_one_pending_place_without_replay`. The
  pull request of this workflow repairs the example test (`test_reference_collaboration.py`)
  and `test_root_cancellation_survives_provider_outage_and_controller_restart`. These repairs
  pass locally and have not run in this workflow yet.
- The step that publishes a capability got `forbidden` two times in seven runs. The probable
  cause is a membership check older than five seconds. The test preparation now repeats the
  same command; the refusal is not reproduced on a local machine.
- `test_busy_workers_leave_owner_control_available_and_capacity_reductions_drain`: one local
  run did not start its jobs in 40 seconds. Six other complete local runs and run 6 passed. The
  cause is not known. The test now shows the wait reasons.
- A token of an issuer with a 300-second life can be refused, because the issuer reads its clock
  two times. The fixture uses 295 seconds. This is the probable cause of rare `unauthenticated`
  answers; it was not reproduced.
- A source that turns signed custody on after use has older records without a first proof. When
  one of them expires, the source refuses all new work. The operator documents do not say this yet.

Run 52464670852 had the 16 known failures and four one-time failures, each in a different
group. Two were the temporary `forbidden` above. PR 95 and PR 96 repair the other two.

Run 52486959298 had the 16 known failures, which PR 100 repairs after this commit, and three
one-time failures:

- `test_lost_delivery_reply_and_provider_restart_preserve_one_accepted_task`: the request
  expired after its 15 seconds, before the slow machine decided. The test now gives 60 seconds.
- `test_reference_collaboration.py`: the online checks of the two results took too long for the
  product's limit of five seconds. It then failed four times locally too. Cause: the service
  image had no compiled standard library, so each short helper process compiled it again. Each
  network request starts one such process to find an address: 113 ms, now 24 ms. The image now
  contains the compiled library. An online check took 1.6 seconds in the middle, now 1.1, and
  the test passes. The test also repeats each check that a late observation left unverified.
- `test_dispatch_releases_staging_after_owner_cancel_or_input_deadline`, expiry case: the
  service correctly kept the job as uncertain after an internal fault. The log does not show
  which fault. It passed locally under processor load, and a lost coordinator lease gives
  another result, so the cause is not known. The test log now shows the fault.

Run 52525419973 is the first run without the broker failures, and its reference test passed.
Three cases failed:

- Two cases of `test_recovery_approved_action_postgres.py` compared the custody records before
  the new service took its coordinator lease, which adds two records. PR 104 makes the test
  wait for the lease.
- `test_owner_file_survives_a_restart_and_refuses_every_other_declaration` did not start: the
  identity fixture failed after 207 seconds. The log did not show the step, so the cause is not
  known. The fixture now prints the failed step and the state of each container. This is the
  only accepted use of the four owner file operations, so this run covers 61 of 65 operations.

Run 52539677936 is the first run with the record of SDK methods and commands. The owner file
test passed, so its failure to start did not return. All 65 operations have an accepted and a
refused answer. Two cases failed:

- One approved action case, without PR 104, for the reason above.
- `test_worker_action_uses_durable_broker_with_current_session` read the custody records two
  times and expected the same list. Between the reads the running service removed an expired
  record, which adds records. The test now requires that the first list did not change.

Run 52556303862 is the first run without a failed test. All 65 operations have an accepted and a
refused answer, and no SDK method or command is left without a real use.

## SDK methods and commands

`python -m tools.surface_coverage` reads the records of all groups. It names each public method
of the SDK clients and each installed command that no real test used with success. The surface
has 70 methods and 67 commands. A service container starts `serve` without the program name;
the record counts it.

The first record had 68 of the 70 methods, but only 30 of the 67 commands as a person uses
them. `tests/integration/owner_commands.py` now signs a person in with
`mycelial auth login`, the real password and second factor, and a local callback. These tests
use the commands that had no real use:

| Commands | Test |
| --- | --- |
| `auth`, `definition`, `diagnostics`, `knowledge`, `performance`, `retention` | `test_owner_commands_postgres.py` |
| `artifact` | `test_owner_artifacts_postgres.py` |
| `goal suspend`, `goal resume`; `goal cancel-task` | `test_goals_postgres.py`; `test_goal_controls_work.py` |
| `goal plan`, `validation`, `task` | `test_reference_collaboration.py` |
| `task cancel`, `task list`, `receipt`; `task recovery` | `test_work_postgres.py`; `test_recovery_postgres.py` |
| `membership suspend`, `membership remove` | `test_network_directory.py` |
| `backup abandon` | `test_network_backup_export_postgres.py` |
| `upgrade plan`, `database migrate` | `test_upgrade_settlement_postgres.py` |

Each of these tests passed locally on Linux x86-64, and in run 52556303862.

## Published operations

The contract publishes 65 operations. `python -m tools.operation_coverage` reads the records
of all groups and names each operation without an accepted or a refused real answer.

Run 52464670852 used 56 of the 65. The other nine:

| Operations | Reason | Now |
| --- | --- | --- |
| `readPeerReceipt`, `listOwnerTasks` | The service did not answer them | Built and tested (PR 94) |
| `parentDelegationAuthority` | Used only between services, which the record does not see | Direct test (PR 94) |
| Four owner file operations | The service did not answer them | Built and tested |
| `readArtifactPeer`, `downloadArtifactPeer` | The service did not answer them | Built and tested |

`test_operation_refusals_postgres.py` sends each served operation without a sign-in, with a
token for another audience and, for most operations, with a token without the scope. The real
service refuses each.

The file tests found a product fault: the listener closed each connection after 10 seconds, so
a larger file, also one between agents, could not arrive. An admitted transfer now has its own
limit of 120 seconds. A 60 MB file was sent, sent again, and received with the correct digest
on a local machine.

Run 52486959298 has the complete record: each of the 65 operations has an accepted and a
refused answer of a real service.

## Separate owners on one host

`test_reference_collaboration.py` now gives the checksum owner its own management issuer,
PostgreSQL cluster, certificate authority and artifact volume. The complete finite goal,
with both reference capabilities, passes across this boundary. One local run, with the
machine profile of the reference guide: passed in 337 seconds.

The test also shows that these are refused: the owner sign-in of each other owner, the network
administrator and an agent's peer token at owner management; a database login of the other
cluster; and a connection without the certificate authority of the other owner. The
[reference guide](../../docs/toolchain/reference-applications.md#running-the-cross-owner-example)
describes the setup.

A service that trusts an issuer for peer tokens only answered an owner request from that
issuer with a service error (503). It now answers `unauthenticated` (401), as for each other
wrong sign-in.

This is one host. It does not replace the two-host part.

## Two hosts

`test_two_hosts.py` puts the checksum owner on a second computer. The
[two-host guide](../../docs/toolchain/two-hosts.md) gives the steps. It passed on 2026-12-29,
at commit `29b9aea`, in 147 seconds, between two computers on one Wi-Fi network:

| Host | Computer | Linux |
| --- | --- | --- |
| A: network, requester, test | MacBook Air, Apple processor | Ubuntu 24.04 ARM64 in Lima 2.3.2, kernel 6.8.0-155, 6 GiB, Docker 29.1.3 |
| B: checksum owner | Windows 10 laptop, x86-64 | Ubuntu 26.04 in WSL 2, kernel 6.18.58.1, 7.7 GiB, Docker 29.10.0 |

The result came back 43 seconds after the request. The test showed the two kernels, the two
database clusters, the refused certificate and the refused owner sign-ins that the guide lists.
No container was left on host A after the run.

The first run stopped in its setup, before it tested MAF: the port range of host B was one
port too short. The guide now has the correct range.

Limits: one run; trusted workers only; host B's Linux machine does not qualify Windows.

## Operator states

Each state has a real-service test in `tests/integration/`:

| State | Test |
| --- | --- |
| Bootstrap | Each service fixture runs the operator commands. `test_private_runtime_pools_cannot_migrate_or_read_foreign_database`: the runtime role can't do the operator's work |
| Migration from an older version | `test_live_authority.py`, `test_retention_sql_cleanup_postgres.py`, `test_network_retention_postgres.py`, `test_recovery_session_schema_postgres.py` |
| Draining | `test_contract_draining_after_receipt_declines_even_while_owner_approval_waits`; `test_upgrade_settlement_postgres.py`: a new version starts only after the old work ended |
| Backup | `test_backup_jobs_cli.py`: the installed command makes and checks an encrypted copy |
| Restore | `test_restore_disk_loss.py`, `test_quarantine_restore_postgres.py`: a restored service only reads |
| Lost database, wrong schema version, lost issuer | `test_installed_service_shows_each_outage_and_recovers` |
| Full disk | `test_delivery_postgres.py`: diagnostics show `degraded` and new work stops |
| Suspended membership | `test_live_authority.py`: diagnostics show `degraded` with the reason |
| Unsupported isolation | `test_network_process_is_separate_and_restricted_profile_fails_readiness`, `test_real_rootless_confinement_is_required`. The configuration is invalid without a launcher |

`test_installed_service_shows_each_outage_and_recovers` is new. With a lost database the
installed service stays live, is not ready, and recovers without a restart. With another
schema version, or without the issuer's keys, a start is refused before the service listens.

## macOS

GitHub's Apple processor machines can't run Docker. An Intel Mac (`macos-15-intel`) can't install
the frozen packages, because `cryptography` 50.0.2 has no ready-made package for it. So the
fixture has a [host process mode](../../docs/toolchain/host-processes.md): PostgreSQL,
Keycloak and the installed service are normal programs, in the versions of the container mode.

The [macOS processes workflow](../../.github/workflows/macos-processes.yml) passed on
2026-12-30 (run 52679451181, commit `5366e6e`): 60 passed in 20 minutes, 1 skipped.

| Item | Tested value |
| --- | --- |
| System | macOS 15.8.3 (24H241), Apple processor |
| Machine | 3 processors, 7 GB of memory |
| Python and Java | 3.14.11 and Temurin 21.0.13 |
| Services | PostgreSQL 17.12 and Keycloak 26.8.4, as host processes |

| Flow | Linux x86-64, host processes | macOS |
| --- | --- | --- |
| Person's sign-in, with the native credential store (Keychain on macOS) | 8 passed | 8 passed |
| Service identity | 23 passed | 23 passed |
| Owner commands | 1 passed | 1 passed |
| Trusted workers | 7 passed, 1 skipped | 7 passed, 1 skipped |
| Work between two agents | 21 passed | 21 passed |

The skipped case needs recovery custody, which needs containers with separate users.
An earlier run (52585977186) passed only the first two rows. The services refused new work
because the disk was 87 percent full; the workflow now makes free space first.

## Lists with pages

The contract has 13 lists with a page cursor. In run 52556303862 the tests read only six of
them past the first page. `tests/integration/pages.py` now reads a list one record at a time, to
its end, and refuses a list with one record. These tests use it, and they passed locally on
2026-12-30, on Linux x86-64:

| List | Test |
| --- | --- |
| `listOwnerGoals` | `test_owner_submission_is_durable_deduplicated_and_budget_controls_preserve_usage` |
| `listOwnerApprovals` | `test_owner_cas_duplicate_commands_and_revocation_cannot_dispatch` |
| `listOwnerObservations` | `test_owner_sdk_reads_provenance_without_values_and_restart_survives` |
| `listDeletionReports` | `test_maintenance_progress_and_owner_pagination_reach_later_candidates` |
| `listMembership` | `test_administrator_suspension_and_removal_survive_ordinary_storage_pressure` |
| `listGoalWork`, `listOwnerValidations` | `test_reference_collaboration.py`, in containers; the others ran as host processes |

`tools/operation_coverage.py` now also fails when a list was never read past its first page. No
full run has happened since this change.

## Acceptance IDs

This ticket gives only its part of each ID. Tickets 35 to 37 verify the security, recovery and
isolation parts.

| ID | Evidence of this ticket |
| --- | --- |
| A01 | `test_work_postgres.py`, `test_workers_postgres.py`, `test_restricted_workers_postgres.py`, `test_reference_collaboration.py`, `test_two_hosts.py` |
| A17, A81 | `test_human_login_keycloak.py`, `test_service_identity_keycloak.py`, `test_operation_refusals_postgres.py`, `test_owner_commands_postgres.py` |
| A24 | `test_network_directory.py` |
| A25, A78 | `test_services_postgres.py`, and the two parts about separate owners above |
| A79 | `test_restricted_workers.py`, `test_restricted_workers_postgres.py` |
| A80 | The operation, command and page records above |
| A83 | `test_reference_collaboration.py`, `test_two_hosts.py` |
