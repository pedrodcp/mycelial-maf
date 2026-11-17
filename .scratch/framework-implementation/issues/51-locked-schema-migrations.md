# 51: Run locked expand/backfill/contract schema migrations

Type: task
Status: ready-for-agent
Blocked by: 32
Milestone: M6
Execution: Not started.
Updated: 2026-11-17

**What to build:** Replace the bare forward `database migrate` with explicit,
locked expand/backfill/contract migration jobs that stop affected admission,
take a permitted backup, verify invariants and probes, and never downgrade a
schema or replay old actions.

## Acceptance criteria

- [ ] Run explicit locked expand/backfill/contract migrations with permitted backups, compatibility/invariant probes and resumable recorded backfills; reject blind schema downgrade or old-action replay.
- [ ] Stop affected dispatch/admission for incompatible transitions, verify counts/invariants and probes, then reopen; failure during migration preserves usage, uncertainty and retained contract identities.
- [ ] Verify through the explicit operator CLI with meaningful denial, race/fault and restart cases; record exact commands/configuration/results and map tests to the A82 migration slice without claiming later gates.

## Design basis

- Split from [32](32-controlled-upgrades-and-admin-recovery.md) (criterion 3) by the user on 2026-11-17.
- [Implementation and operations](../../framework/implementation-and-operations.md) "Migrations, upgrade and recovery procedures"; [workload and release gates](../../framework/workload-and-release.md) "Upgrade and restore".

## Comments

- 2026-11-17: Deferred out of 32 at the user's scope decision; no implementation started.
