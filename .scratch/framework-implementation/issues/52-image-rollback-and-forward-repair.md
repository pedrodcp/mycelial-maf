# 52: Exercise image rollback, forward repair and drain/migration faults

Type: task
Status: done
Blocked by: 32, 51
Milestone: M6
Updated: 2026-12-30

**What to build:** Demonstrate compatible image rollback and forward repair, and
failure during drain or migration, without resetting usage, uncertainty or
retained contract identities.

## Acceptance criteria

- [x] Exercise compatible image rollback/forward repair and failure during drain/migration without resetting usage, uncertainty or retained contract identities.
- [x] Use the service image and the ticket 32 drain/settlement procedure through public API/SDK/CLI surfaces, including restart and race cases.
- [x] Record exact commands/configuration/results and map evidence to the A82 slice without claiming later gates.

## Design basis

- Split from [32](32-controlled-upgrades-and-admin-recovery.md) (criterion 4) by the user on 2026-11-17.
- [Controlled upgrade guide](../../../docs/toolchain/upgrades.md).

## Answer

PR: [#143](https://github.com/pedrodcp/mycelial-maf/pull/143)

One drill with real images, in `tests/integration/test_image_rollback_postgres.py`. The service
is killed in a drain, the image goes forward and back, a release fails in its migration, and a
repaired release continues. The unknown work, the accepted contract and the usage stay the same
at each step, and no build works on a closed database.

The drill needed no change of the service. The operator steps are in the
[upgrade guide](../../../docs/toolchain/upgrades.md#roll-back-an-image).

Commands, results and limits: [52-validation.md](../52-validation.md).

## Comments

- 2026-11-17: Deferred out of 32 at the user's scope decision; no implementation started.
