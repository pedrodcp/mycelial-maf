# 53: Recover sole-administrator access offline

Type: task
Status: ready-for-agent
Blocked by: 32
Milestone: M6
Execution: Not started.
Updated: 2026-11-17

**What to build:** An explicit offline operator procedure restores exactly one
network administrator without resurrecting old authority.

## Acceptance criteria

- [ ] Document and demonstrate offline protected sole-admin recovery: fence changes, authenticate the operator/replacement MFA principal, advance authority revision, revoke old authority and audit restoration of exactly one administrator.
- [ ] Verify denial of old sessions/keys, stale membership events and concurrent admin changes, including restart and race cases (A61 slice).
- [ ] Record exact commands/configuration/results and map evidence to A61/A82 slices without claiming later gates.

## Design basis

- Split from [32](32-controlled-upgrades-and-admin-recovery.md) (criterion 5) by the user on 2026-11-17.
- [Implementation and operations](../../framework/implementation-and-operations.md) "Lost sole-admin recovery".

## Comments

- 2026-11-17: Deferred out of 32 at the user's scope decision; no implementation started.
