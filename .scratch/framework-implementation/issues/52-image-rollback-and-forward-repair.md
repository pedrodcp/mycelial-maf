# 52: Exercise image rollback, forward repair and drain/migration faults

Type: task
Status: ready-for-agent
Blocked by: 32, 51
Milestone: M6
Execution: Not started.
Updated: 2026-11-17

**What to build:** Demonstrate compatible image rollback and forward repair, and
failure during drain or migration, without resetting usage, uncertainty or
retained contract identities.

## Acceptance criteria

- [ ] Exercise compatible image rollback/forward repair and failure during drain/migration without resetting usage, uncertainty or retained contract identities.
- [ ] Use the service image and the ticket 32 drain/settlement procedure through public API/SDK/CLI surfaces, including restart and race cases.
- [ ] Record exact commands/configuration/results and map evidence to the A82 slice without claiming later gates.

## Design basis

- Split from [32](32-controlled-upgrades-and-admin-recovery.md) (criterion 4) by the user on 2026-11-17.
- [Controlled upgrade guide](../../../docs/toolchain/upgrades.md).

## Comments

- 2026-11-17: Deferred out of 32 at the user's scope decision; no implementation started.
