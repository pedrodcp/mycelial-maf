# Ticket 49 validation (in progress)

Ticket [49](issues/49-recovery-epoch-linkage-and-reconciliation.md) and its
[matrix](49-epoch-matrix.md). This record grows with each work package. The ticket is
still open, and no restored operation is enabled.

## Environment

A 4-CPU cloud container with real PostgreSQL, Keycloak and custody containers, as in the
[ticket 46 recipe](46-validation.md). Common variables:
`MYCELIAL_SERVICE_IMAGE=mycelial-service-compat:local`,
`MYCELIAL_FIXTURE_DATABASE_MIB=512`, `MYCELIAL_FIXTURE_AGENT_CPUS=2` and
`MYCELIAL_AGE_BINARY`. The cases run one at a time. This is no reference-host result.

## Installed results (2026-12-29)

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_epoch_postgres.py`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 1 passed, 58 s |
| `test_recovery_epoch_postgres.py -k planned`, same switch | 1 passed, 47 s |
| `test_recovery_session_decisions_postgres.py -k degrade`, `MYCELIAL_RECOVERY_SESSION_INTEGRATION=1` | 1 passed, 29 s |
| `test_recovery_delivery_ingest_postgres.py -k keeps_its_slot`, `MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1` | 1 passed, 59 s |
| `test_recovery_session_continuation_postgres.py -k "closed_gap or reconciled_stop"`, `MYCELIAL_RECOVERY_SESSION_INTEGRATION=1` | 2 passed |
| `test_recovery_worker_reconcile_postgres.py -k closed_gap`, `MYCELIAL_RECOVERY_WORKER_RECONCILE_INTEGRATION=1` | 1 passed, 114 s |
| `test_restore_reconciliation_postgres.py -k current_approval`, `MYCELIAL_RESTORE_RECONCILIATION_INTEGRATION=1` | 1 passed, 59 s |
| `test_restore_reconciliation_postgres.py -k direct`, same switch | 1 passed, 7 s |
| `test_restore_membership_postgres.py`, `MYCELIAL_RECOVERY_MEMBERSHIP_REPLAY_INTEGRATION=1` | 1 passed, 56 s |

## Loss of a source in its second epoch

`test_restore_epoch_postgres.py` makes an archive in epoch 1, does a planned stop, fences
two more generations in epoch 2 and then destroys the database volume.

| Measure | Value | What it covers |
| --- | --- | --- |
| Acknowledged control records lost | 0 | the last fence is in the rebuilt state |
| Control RPO | 0.596 s | from the last acknowledged change to the end of the volume loss |
| Read-only RTO | 5.237 s | custody restart, archive import in a new target, projection |
| Live membership check | 0.312 s | measured apart, in the reconciliation test, for two members |

The database is almost empty, so these times show the method and not a full-size agent.

| Fault | Result |
| --- | --- |
| Source writes while a projection reads custody | the projection has one of the two valid generations |
| Failed commit of the target projection | refused; a later try gives the same root |
| Another epoch, head, floor or authority in the reader profile | refused by the target (`restore_journal_identity_mismatch`) |
| Missing or changed baseline file in custody | refused; the accepted projection stays |
| Custody down during a coverage report | the report fails, stays due, and is recorded once later |

The changed profiles are refused by the binding of an existing target. The refusals in the
journal reader itself have unit tests only.

## Not covered yet

- One case that has the custody outage and all steps of the planned stop together. The gaps
  above come from a real refusal or outage, and the operator's own closure code removes them
  without the other steps.
- Installed cases that assert each new replay of work package 2.
- The answers of a peer, an adapter and an original owner in the live checks: local stand-ins.
- Gaps of expired events without a signed receipt, `deletion` coverage, the archive of closed epochs and the
  allocation query, which are not built.
- Standards and Spec review.
