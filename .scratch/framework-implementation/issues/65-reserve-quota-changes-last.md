# 65: Reserve ordinary quota changes last

Type: task
Status: done
Blocked by: None
Milestone: M5
PR: [#82](https://github.com/pedrodcp/mycelial-maf/pull/82)
Updated: 2026-12-28

**What to build:** Custody allows one pending quota owner, and a SQL rollback does
not close its reservation. An ordinary quota change was reserved at its first
charge, before the later checks of the same operation. An operation that a later
check refused left its reservation open, and other storage changes then waited
for an exact retry. Reserve an ordinary change after all these checks.

## Acceptance criteria

- [x] A PostgreSQL integration case fails before the change and passes after it.
- [x] An ordinary quota change makes each local check at its first charge and is
  reserved in custody immediately before the SQL commit. Nothing commits without
  its reservation. Change identities stay the same.
- [x] A mandatory change, and a charge in a savepoint, are still reserved at once,
  so that a stop or a restriction can continue with a gap during a custody outage.
- [x] A delivery makes each check that can refuse a receipt before its first charge.
- [x] The checks in `AGENTS.md` pass.

## Answer

- `QuotaCaptureTransaction` makes each local check at the first charge, and `save`
  asks custody last. `DeliveryStore._receive` checks its own limits before it charges.
- `test_refused_event_leaves_other_work_available` uses real PostgreSQL and custody.
  Before the change, the same steps refused each later event and the event
  processing with `journal_capture_pending`.
- Results on Linux x86-64, Python 3.14.11, PostgreSQL 17.12: `tools/check.py` passed,
  and so did all 7 cases of `test_recovery_delivery_ingest_postgres.py`. The quota
  accounting (4) and child work (5) cases passed on the commit before ticket 62 WP2b.

## Known limits

- A process that stops between the reservation and the SQL commit, or a SQL commit
  that fails, still leaves the reservation open until the exact retry.
- A refusal after a charge in a savepoint does the same.
- A mandatory change is reserved at once, so a later refusal in the same operation
  also leaves its reservation open.
- Custody is asked last, so the last permission check of an operation can be up to
  1.5 seconds older at the SQL commit than before.
