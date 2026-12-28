# 61: Capture the retention changes to saved checkpoints

Type: task
Status: done
Blocked by: 47
Milestone: M5
PR: [#73](https://github.com/pedrodcp/mycelial-maf/pull/73)
Updated: 2026-12-28

**What to build:** Two retention paths change saved checkpoint control state, and
no capture ticket owns either one. Ticket 47 WP4 found both while closing K3/K4
([47-session-matrix.md](../47-session-matrix.md), rows K3 and K4). Ticket 41
(retention and deletion capture, [41-deletion-matrix.md](../41-deletion-matrix.md))
covers neither.

1. The retention-policy trigger shortens a checkpoint's bound without any record.
   `control.tighten_retention_policy()` (created in
   `src/mycelial/services/migrations/versions/v0025.py:807`, attached by the
   trigger `persist_retention_decreases` at `:913-919`) runs on a
   `control.retention_policy` update. When `knowledge_seconds` is
   lowered, it runs `UPDATE control.worker_checkpoints SET delete_by=least(...)`
   (`v0025.py:851-855`). No migration after v0025 redefines it. The shortened
   `delete_by` reaches custody only later and indirectly: as the `deleteBy` of a
   `worker_checkpoint_state_removed` record (ticket 31 R7, ticket 47 K4), and
   only once the state is actually removed. Until then, a restore uses the
   longer captured bound (ticket 31 `deleteBy`, or the W2 `CheckpointState.deleteBy`).
   K2/K3 deny only from the live row.
2. The retention sweep quarantines a checkpoint without any record.
   `RetentionStore._poll_local` (`src/mycelial/services/retention.py:597-609`) inserts
   `control.retention_quarantine(kind='worker_checkpoints', record_key, reason=
   'source_evidence_missing')` for a preview item whose source is unknown. This
   is a local restriction on a captured checkpoint, and custody never sees it.

## Triage decision (2026-12-28)

The user chose **"Copy both limits"**: the shortened `delete_by` and the
quarantine each get an independently durable record. The recommendation on the
same decision card was to put both in the `deletion` scope, because retention
rules cause both. The reason: without a record, a restore could keep a checkpoint
past the shortened bound, or lose its quarantine, once ticket 50 re-enables
restored work. Neither change relies on a written fail-closed proof instead.

## Acceptance criteria

- [x] Decide, with the user, which of the two changes need an independently
  durable record, and which scope owns each (`deletion` or `session`). Record
  the decision and its reason in this issue. A change that needs no record must
  have a written proof that restore stays fail-closed without it: a restored
  checkpoint can't be continued past the shortened bound, and a quarantined
  checkpoint stays quarantined.
- [x] For each change that needs a record: a closed, typed, bounded capture
  with intent before the SQL, the SQL and an immutable relay in one
  transaction, and terminal publication before any dependent fresh use. A
  retention restriction is mandatory: during custody outage it still commits,
  with a sticky gap, and dependents stay denied. Records hold only IDs, digests,
  closed states and the original clocks. Shortening never lengthens a bound.
- [x] The custodian and the restore reader authenticate the new records (exact
  checkpoint, ticket 31 or W2 creation, producer and original bound), and the
  checkpoint projection applies only the shorter bound or the quarantine.
- [x] Tests: unit tests for normal behaviour, custody outage, interrupted SQL
  or publication, exact retry, and a forged or lengthened bound. Each security
  test must fail before its code exists. Add PostgreSQL integration cases that
  run the real v0025 trigger and the retention sweep, gated like the other
  ticket 47 cases.
- [x] Run the native checks listed in `AGENTS.md`, and record the exact
  commands and results. `session` and `deletion` stay uncovered, and restored
  work stays quarantined (tickets 49 and 50).

## Comments

- 2026-11-22: Split from ticket 47 WP4/WP5 by coordinator direction. No
  implementation started.
- 2026-12-28: Triaged with the user (see Triage decision). Status
  `ready-for-agent`. The new records add relay bytes, so ticket 62 must cover
  this family if this ticket lands first.
- 2026-12-28: Implemented. An independent review found four faults in the first
  version; all are fixed (see "As built" in [61-design.md](../61-design.md)).

## Answer

- **Shorter bound:** no new record. The published `original_retention_floor` already
  proves the policy decrease. The checkpoint projection now applies it, and a
  continuation waits for its publication. A bound that changed without a reserved
  floor leaves one permanent gap row for that checkpoint.
- **Quarantine:** the new `worker_checkpoint_quarantined` record. The custodian and
  the restore reader bind it to the one committed creation (ticket 31 or W2).
- Schema 84 (`0084_checkpoint_limits`), table set `control-v84`.

Results on Linux x86-64, Python 3.14.7, PostgreSQL 17.11, with the service image
built from this change:

```sh
python -m pytest -q -n 4 tests --ignore=tests/integration          # 1128 passed
MYCELIAL_RECOVERY_WORKER_CHECKPOINT_INTEGRATION=1 python -m pytest -q \
  tests/integration/test_recovery_worker_checkpoint_postgres.py \
  -k "shorter or quarantine or original_expiry or state_expiry"    # 5 passed
MYCELIAL_RECOVERY_SESSION_INTEGRATION=1 python -m pytest -q \
  tests/integration/test_recovery_session_continuation_postgres.py \
  -k "w2_creation or removal"                                      # 2 passed
```

`tools/check.py` passed. The other gated PostgreSQL cases were not run.

Known limits:

- A checkpoint with a gap from before schema 84 can never be continued. No record can
  prove its original policy change.
- The new relay table is not reclaimed yet. Ticket 62 must cover it.
- `session` and `deletion` stay uncovered, and restored work stays quarantined.
