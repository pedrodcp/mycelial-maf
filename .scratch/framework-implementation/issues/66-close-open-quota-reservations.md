# 66: Close open quota reservations

Type: task
Status: done
Blocked by: 62
Milestone: M5
PR: [#101](https://github.com/pedrodcp/mycelial-maf/pull/101)
Updated: 2026-12-29

**What to build:** Ticket 65 reserves an ordinary quota change last. Its known limits
name the cases that remain: an operation can still end between its reservation in
custody and its SQL commit. Give the owner of a storage change a safe way to close
such a reservation without the exact retry of the first operation.

## Acceptance criteria

- [x] A PostgreSQL integration case stops an operation between its reservation and
  its SQL commit. It fails before the change and passes after it.
- [x] The next storage change can close the open reservation and then continue.
- [x] A closed reservation changes no quota total, and its record stays in custody.
- [x] The exact retry of the first operation still charges its storage only once.
- [x] Only the same service and key can see or close its own reservations.
- [x] The relay reclaim of ticket 62 keeps its rules.
- [x] The checks in `AGENTS.md` pass.

## Answer

- When custody refuses a storage change with `journal_capture_pending`, the source
  holds the lock of the `control.storage_usage` row. It asks custody for its own
  open reservations (new read `open_quota`) and closes each one that has no relay
  and no gap in SQL. The closing record has the same totals before and after, and
  adds no SQL relay. Then the source reserves its own change again.
- An open retention refund stays open, because SQL holds its fixed identity.
- The exact retry of the first operation reserves with its next identity. One charge
  has at most 16 identities. All readers start at the first identity, so the names in
  other records do not change.
- A reservation from a savepoint is confirmed again before the SQL commit. The
  rollback of a savepoint releases the storage lock.

- The crash case fails before the change with `temporarily_unavailable` and passes after
  it. Two older cases expected the block; they now expect that the next change continues.
- Results on Linux x86-64, Python 3.14.11, PostgreSQL 17.12: `tools/check.py` passed, and
  so did the custody, quota, relay reclaim, delivery, goal, session and action cases. Some
  cases fail in the same way without this change: `live_planning` and the end step of the
  allocation cases. One restore case did not run, because it needs an older image.

## Known limits

- An action relay names the first identity of its charge. If the charge used a later
  one, the relay reclaim can delete that quota relay earlier. Custody then proves it.
