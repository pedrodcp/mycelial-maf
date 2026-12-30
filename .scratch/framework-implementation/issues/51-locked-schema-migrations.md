# 51: Run locked expand/backfill/contract schema migrations

Type: task
Status: done
Blocked by: 32
Milestone: M6
Updated: 2026-12-30

**What to build:** Replace the bare forward `database migrate` with explicit,
locked expand/backfill/contract migration jobs that stop affected admission,
take a permitted backup, verify invariants and probes, and never downgrade a
schema or replay old actions.

## Acceptance criteria

- [x] Run explicit locked expand/backfill/contract migrations with permitted backups, compatibility/invariant probes and resumable recorded backfills; reject blind schema downgrade or old-action replay.
- [x] Stop affected dispatch/admission for incompatible transitions, verify counts/invariants and probes, then reopen; failure during migration preserves usage, uncertainty and retained contract identities.
- [x] Verify through the explicit operator CLI with meaningful denial, race/fault and restart cases; record exact commands/configuration/results and map tests to the A82 migration slice without claiming later gates.

## Design basis

- Split from [32](32-controlled-upgrades-and-admin-recovery.md) (criterion 3) by the user on 2026-11-17.
- [Implementation and operations](../../framework/implementation-and-operations.md) "Migrations, upgrade and recovery procedures"; [workload and release gates](../../framework/workload-and-release.md) "Upgrade and restore".

## Answer

PR: [#142](https://github.com/pedrodcp/mycelial-maf/pull/142)

`mycelial database plan` and `mycelial database migrate`
([guide](../../../docs/toolchain/migrations.md)), in
`src/mycelial/services/schema_migration.py` and `database_cli.py`.

- One job per database, with a session lock and a record of its steps and batches.
- A database in use needs a signed backup of its old schema that is less than one hour old and
  newer than the last work of the service.
- `contract` and `backfill` steps need a stopped service. Between its transactions the job
  stores a version that every build refuses.
- Lower usage, a changed action state or a lost contract identity undoes the step.
- A stopped job continues at its last complete batch. An older schema is never made again.

Tests, commands, results and limits: [51-validation.md](../51-validation.md).

## Comments

- 2026-11-17: Deferred out of 32 at the user's scope decision; no implementation started.
