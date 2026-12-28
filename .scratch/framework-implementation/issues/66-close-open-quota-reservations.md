# 66: Close open quota reservations

Type: task
Status: ready-for-agent
Blocked by: 62
Milestone: M5
Updated: 2026-12-28

**What to build:** Ticket 65 reserves an ordinary quota change last. Its known limits
name the cases that remain: an operation can still end between its reservation in
custody and its SQL commit. Give the owner of a storage change a safe way to close
such a reservation without the exact retry of the first operation.

## Acceptance criteria

- [ ] A PostgreSQL integration case stops an operation between its reservation and
  its SQL commit. It fails before the change and passes after it.
- [ ] The next storage change can close the open reservation and then continue.
- [ ] A closed reservation changes no quota total, and its record stays in custody.
- [ ] The exact retry of the first operation still charges its storage only once.
- [ ] Only the same service and key can see or close its own reservations.
- [ ] The relay reclaim of ticket 62 keeps its rules.
- [ ] The checks in `AGENTS.md` pass.
