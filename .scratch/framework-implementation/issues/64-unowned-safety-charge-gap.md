# 64: Give every unattended task expiry an owned storage charge

Type: task
Status: done
Blocked by: None
Milestone: M5
PR: [#73](https://github.com/pedrodcp/mycelial-maf/pull/73)
Updated: 2026-12-28

**What to build:** When a request or task passes a deadline, the service closes it
without a command or message. That mandatory change charges storage for its child
relay. With accounting capture on, the charge had no quota owner, so it left a
permanent `storage_usage` gap although custody was available.

## Acceptance criteria

- [x] A PostgreSQL integration case fails before the change and passes after it.
- [x] An unattended mandatory change owns its storage charge with a deterministic
  identity, publishes its relay, and leaves no accounting gap. A retry after a
  rollback joins the same reservation.
- [x] A mandatory charge that meets a committed but unpublished quota change
  finishes that change first, and leaves no gap.
- [x] During a custody outage the change still commits and its child gap stays visible.
- [x] Every other mandatory relay that charges storage has an owner.
- [x] The checks in `AGENTS.md` pass.

## Answer

- `ChildCapture.save` binds the reserved child intent as the quota owner before the
  charge, as the session and delivery captures already do. An owner that a command
  or message bound earlier is kept.
- The owner must be the exact child intent. A first version used a new owner for each
  attempt. The real test refuted it: custody allows one pending quota owner, and the
  reservation of a rolled-back attempt still counted.
- `AccountingCapture._reserve` lets a mandatory quota change complete the committed
  quota relays in custody and reserve again, within its own deadline. It reads on the
  caller's connection, because a stop command may hold the only control connection.
  An ordinary change is still refused and retried.
- `WorkStore.poll` runs each due task in its own transaction and retries a rolled-back
  task once, before the next task. The task then joins its own reservation.

The other safety charges were read, not run. Session, delivery, action, worker stop,
task, consent, authority, membership and allocation captures bind an owner first.
The operator commands (identity revocation, retention floor, registration) use a
connection without quota capture.

Two independent reviews ran. They found a pool wait in the first `_reserve` and a wrong
claim about rolled-back reservations. Both are repaired as described above.

Results on Linux x86-64, Python 3.14.7, PostgreSQL 17.11:

```sh
MYCELIAL_RECOVERY_CHILD_INTEGRATION=1 python -m pytest -q \
  tests/integration/test_recovery_child_work_postgres.py           # 5 passed
```

- Without the change, `input_missing` failed with one `storage_usage` gap.
- `deadline_elapsed` sends unrelated messages while the deadline passes. With an image
  that waits 0.25 s before each publication, it passed with the change and failed with
  a `storage_usage` gap without the `_reserve` change.

Known limits:

- A gap row written before this change stays. Nothing proves what that charge was.
- A mandatory change still leaves an accounting gap when custody stops between its
  child reservation and its storage reservation, when custody is too slow for its
  deadline, or when another owner reserved, rolled back and did not retry yet.
