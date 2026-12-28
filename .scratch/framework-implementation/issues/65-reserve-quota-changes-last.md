# 65: Reserve ordinary quota changes last

Type: task
Status: in-progress
Blocked by: None
Milestone: M5
Updated: 2026-12-28

**What to build:** Custody allows one pending quota owner, and a SQL rollback does
not close its reservation. An ordinary quota change was reserved at its first
charge, before the later checks of the same operation. An operation that a later
check refused left its reservation open, and other storage changes then waited
for an exact retry. Reserve an ordinary change after all these checks.

## Acceptance criteria

- [ ] A PostgreSQL integration case fails before the change and passes after it.
- [ ] An ordinary quota change makes each local check at its first charge and is
  reserved in custody immediately before the SQL commit. Nothing commits without
  its reservation. Change identities stay the same.
- [ ] A mandatory change, and a charge in a savepoint, are still reserved at once,
  so that a stop or a restriction can continue with a gap during a custody outage.
- [ ] A delivery makes each check that can refuse a receipt before its first charge.
- [ ] The checks in `AGENTS.md` pass.

## Known limits

- A process that stops between the reservation and the SQL commit, or a SQL commit
  that fails, still leaves the reservation open until the exact retry.
- A refusal after a charge in a savepoint does the same.
- A mandatory change is reserved at once. If a later step of the same operation then
  refuses it, for example at the gap limit during a custody outage, its reservation
  stays open until the exact retry.
- Custody is asked last, so the last permission check of an operation can be up to
  1.5 seconds older at the SQL commit than before.
