# Ticket 50 validation

Ticket [50](issues/50-proven-safe-restore-reenablement.md) and its
[matrix](50-reenablement-matrix.md). Only work package 1 has code. No command opens the gate.

## Work package 1: the gate (2026-12-30)

The environment is the one of the [ticket 49 validation](49-validation.md). The cases ran one
at a time. This is no reference-host result.

| Command (`pytest -q -s`) and switch | Result |
| --- | --- |
| `test_restore_gate_postgres.py`, `MYCELIAL_SERVICE_INTEGRATION=1` | 8 passed, 42 s |
| `test_services_postgres.py`, same switch | 7 passed, 1 failed (see below) |
| `test_restore_epoch_postgres.py`, `MYCELIAL_RECOVERY_BASELINE_INTEGRATION=1` | 3 passed, 147 s |
| `test_recovery_epoch_postgres.py` and `test_recovery_baseline_postgres.py`, same switch | 4 passed, 174 s |
| `test_control_backup_export_postgres.py`, `MYCELIAL_BACKUP_EXPORT_INTEGRATION=1` | 9 passed, 56 s |
| `test_network_backup_export_postgres.py`, `MYCELIAL_NETWORK_BACKUP_EXPORT_INTEGRATION=1` | 7 passed, 549 s |
| `test_quarantine_restore_postgres.py`, `MYCELIAL_RESTORE_INTEGRATION=1` | 4 passed, 71 s |
| `test_recovery_session_schema_postgres.py`, `MYCELIAL_RECOVERY_SESSION_INTEGRATION=1` | 3 passed, 42 s |

The one failure is `test_hardened_tls_service_and_diagnostics_sdk_cli`. It reads
`/sys/fs/cgroup/pids.max`, which a computer with control groups version 1 does not have. The
required check `service-foundation (services)` runs this case on version 2.

What the gate cases show: an agent without a restore has no gate; each class opens only its
own tables and needs each class below it; a held identity is refused in an open class; the
runtime role can close a class and cannot open one; an ended class is closed; a disable waits
for the present transaction and stops the next one; a job in a closed class can stop but
cannot start or continue.
