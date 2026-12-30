# 53: Recover sole-administrator access offline

Type: task
Status: done
Blocked by: 32
Milestone: M6
Updated: 2026-12-30

**What to build:** An explicit offline operator procedure restores exactly one
network administrator without resurrecting old authority.

## Acceptance criteria

- [x] Document and demonstrate offline protected sole-admin recovery: fence changes, authenticate the operator/replacement MFA principal, advance authority revision, revoke old authority and audit restoration of exactly one administrator.
- [x] Verify denial of old sessions/keys, stale membership events and concurrent admin changes, including restart and race cases (A61 slice).
- [x] Record exact commands/configuration/results and map evidence to A61/A82 slices without claiming later gates.

## Design basis

- Split from [32](32-controlled-upgrades-and-admin-recovery.md) (criterion 5) by the user on 2026-11-17.
- [Implementation and operations](../../framework/implementation-and-operations.md) "Lost sole-admin recovery".

## Answer

PR: [#146](https://github.com/pedrodcp/mycelial-maf/pull/146)

`mycelial administrator status` and `mycelial administrator recover`
([guide](../../../docs/toolchain/administrator-recovery.md)), in
`src/mycelial/services/administrator_recovery.py` and `administrator_cli.py`.

- The network must be stopped. The first transaction disables the old administrator, and the
  network cannot start before a new one is registered.
- The new person signs in with the second factor at the issuer that the network trusts.
- The last transaction gives the authority to exactly this person. Each step adds 1 to the
  authority revision in an append-only history (schema `0107_administrator_recovery`).
- A stopped command continues with the same command. A known identity never returns.

Tests, commands, results and limits: [53-validation.md](../53-validation.md).

## Comments

- 2026-11-17: Deferred out of 32 at the user's scope decision; no implementation started.
