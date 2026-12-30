# Schema migrations

Ticket: [51 — Run locked expand/backfill/contract schema migrations](../../.scratch/framework-implementation/issues/51-locked-schema-migrations.md).

`mycelial database migrate` changes the tables of one database to the schema of the
installed build. It is one job with a lock, a record and checks. It never goes back to an
older schema, and it never sends an external action again.

## Procedure for a database in use

1. **Show the steps.** Run this with the new build. It changes nothing.

   ```sh
   mycelial database plan --migrator migrator.toml
   ```

   `backupRequired` and `stopRequired` tell what the job needs.

2. **Stop the service**, if `stopRequired` is true.

3. **Make a backup with the old build.** Only the build of the present schema can read it.

   ```sh
   mycelial backup create --config backup-job.toml
   ```

4. **Run the job with the new build**, less than one hour after the backup.

   ```sh
   mycelial database migrate --migrator migrator.toml --backup-config backup-job.toml --backup-id ID --runtime-role ROLE
   ```

   `--runtime-role` names the login of the service and gives it the reviewed rights for the
   new schema. Without it, call `grant_runtime` yourself.

5. **Start the new build.** An old build refuses to start after a `contract` step.

An empty database needs no backup. A second start of a complete job only runs the checks.

## Phases

Each new revision file has a line `phase = "…"`. A file without it counts as `contract`.
All revisions up to `0106_restored_event_holds` are `contract`.

| Phase | Use it for | Effect |
| --- | --- | --- |
| `expand` | An addition that the code of the previous revision can ignore | That code may keep running |
| `backfill` | Many rows; the file also has `backfill(connection, cursor)` | One batch per transaction. The cursor is stored with its batch |
| `contract` | Each other change | No older code may use the result |

`backfill` changes one bounded batch and returns the next cursor, or `None` at the end.

When all steps are `expand`, the service can stay on. Install the new build soon: the old
build cannot make a backup of the new schema, and runs no operator task there.

## How the job keeps the service out

- Each service transaction reads the schema version first. The job locks that value. It
  waits up to 10 seconds for transactions that started before, and new ones wait or fail.
- Before a `contract` or `backfill` step, the job also refuses while a login that can change
  the usage of the service is connected.
- Between two transactions of a job, the stored version is `closed_for_migration`. Every
  build refuses it, also a build that is older than this guide.
- Two jobs cannot run at the same time.

## Checks

Before the end of each group of steps, the job compares the database with its start:

- Usage of storage, delivery and work slots did not become lower.
- Identities, permissions, accepted contracts, tasks and goals are the same.
- Each external action, transfer and message has the same state. An uncertain action stays
  uncertain.
- The control tables are exactly the reviewed list, and no index or constraint is half ready.

A difference undoes the group. The comparison uses counts and 64-bit digests. It finds
mistakes of a migration, not a hostile operator.

## After a failure

| Situation | Database | What to do |
| --- | --- | --- |
| Failure before the first group ends | Unchanged | Start the old build, or repair and run the job again |
| Failure during or after a backfill | Closed, with all complete batches | Run `database plan`, then `database migrate` again. It needs no second backup |
| The last step is wrong | Closed | Install a repaired build and run the job again |

| Code | Meaning |
| --- | --- |
| `migration_backup_required` | The database is in use and no backup is named |
| `migration_backup_mismatch` | The backup is of another database or another schema |
| `migration_backup_too_old` | The backup is older than one hour |
| `migration_backup_before_stop` | The service worked after the backup |
| `migration_service_connected` | The service is still connected |
| `migration_in_progress` | Another job has the lock |
| `migration_invariant_failed` | A step changed a protected value; the group is undone |
| `migration_schema_mismatch` | The tables differ from the reviewed list; the group is undone |
| `schema_newer_than_build` | A newer build made this schema |

## Limits

- The job does not make the backup. An installation without a permitted backup cannot
  migrate a database in use.
- A backfill always closes the service, also after an `expand` step.
- `migration_backup_before_stop` uses the lease of the coordinator and the stored proofs of
  requests. Stop the service before the backup; do not rely on this check.
- The drill of an image rollback is [ticket 52](../../.scratch/framework-implementation/issues/52-image-rollback-and-forward-repair.md).

Evidence: [51-validation.md](../../.scratch/framework-implementation/51-validation.md).
