# Ticket 48 independent code review

Read-only review of `git diff origin/develop...HEAD` on branch
`claude/48-delivery-capture` at `069a8e2` (worktree `.claude/worktrees/t48`,
develop `de6d05a`), against the frozen [delivery matrix](../48-delivery-matrix.md)
(rows V1–X5, decisions 1–38), ADR 0002 and AGENTS.md. No source file was
edited. No installed (PostgreSQL) run was made.

Native run: the five `tests/test_delivery_capture*.py` files, 138 passed in
2 s (`-p no:cacheprovider`). Mutation sample in a scratch copy: removing the
D2 publication before `transport` in `dispatch_one`, and letting a P3 relay
that fell back to a gap keep its slot release, made 10 tests fail. The
ordering and gap tests are not vacuous.

CONFIRMED means the code path was traced end to end. PLAUSIBLE means the path
exists but depends on runtime conditions that were not reproduced.

## Verdict

No confirmed critical bypass. In every owner traced (V1–V3, P1–P3, D1–D3,
X1), the intent is reserved before the owning SQL. The relay or gap is saved
in the same transaction. The delivery terminal is published before the 202,
the `process_one`/`dispatch_one` return, the transport call or the next claim.
Accounting relays are published by `RuntimePool.begin` after commit, before
the delivery terminal. Mandatory V3 and P3 commit a gap during a custody
outage and on read errors inside their savepoints. No path records `recorded`,
refunds a slot or derives non-delivery without a validated `ApiReceipt`.

## Findings

| ID | Sev | Status | Location | Finding | Resolution |
| --- | --- | --- | --- | --- | --- |
| R-1 | Low–medium | PLAUSIBLE | `reassessment.py:_tick` (the `_require_woken_delivery` call before `SET holder`); `_route_event` → `_wake` reuse branch | The decision 36 guard is a check and then a use, with no lock between them. P2 can reuse a pending evaluation (`_wake` returns it without locking it) and insert its `goal_events` link. The foreign key takes only `KEY SHARE`, which does not conflict with the tick's `NO KEY UPDATE`. If P2 commits after the tick's guard query but before the tick uses the evaluation, the tick then evaluates and plans an evaluation whose waking P2 terminal is still unpublished. With accounting enrolled, P2's `UPDATE ... quota_event_operation_id` makes the tick wait for P2's commit, and the tick then continues without re-checking. The outcome-check and planning-retry callers have the same shape. | Fixed (decision 39). `_require_woken_delivery` takes the storage lock and the evaluation row lock before its query, so the check and the use are atomic in the tick, outcome-guard and planning-retry transactions. P2 re-reads the evaluation under the storage lock and refuses to link one that is no longer `pending` (`_require_pending_link`). Tests: `test_a_p2_link_committed_while_the_check_waits_for_its_lock_is_seen[tick,outcome,retry]`, `test_p2_never_links_an_evaluation_that_a_tick_claimed_meanwhile`, `test_inactive_ingest_links_without_the_pending_check` (`tests/test_delivery_capture_ingest.py`). The first two fail when their code is reverted. |
| R-2 | Low | CONFIRMED | `coordinator.py:_claimed_state`, `_recorded_state` (`quotaChangeId: None`), `_processed_state` (built before `save`); `recovery_delivery_changes.py:save` | `save` always charges `RELAY_BYTES` (32 KiB) under a bound quota owner: the D2 or D3 intent's custody transaction, or `uuid5(receipt, "process-inbox")` for P1. With accounting enrolled, every D2 and D3 transaction therefore commits a ticket 44 storage change. A P1 transaction with no outbox intent and no handler charge also commits one. The capsules still record `quotaChangeId: null`. The P1 state is built before the relay charge. Decision 28's premise that D2 and D3 "charge nothing" is incorrect. The matrix rule "when a delivery transaction also charges storage, the capsule names the ticket 44 quota change ID" is not met, unlike P2 (decision 26). Acknowledgement ordering is not affected. | Fixed (decision 40; decisions 26 and 28 corrected). After the relay charge, `save` names the transaction's first-wins storage change (`name_storage_change`): it fills a `null`, keeps an equal one and refuses a foreign one. Tests: `test_every_relay_names_the_storage_change_its_transaction_commits[D2,D3,P1,P3]`, `test_a_named_storage_change_must_be_the_transactions_own`, `test_without_accounting_the_relay_names_no_storage_change` (`tests/test_delivery_capture.py`). The installed D1–D3 case checks that D2 and D3 name a committed ticket 44 change when accounting is enrolled. |
| R-3 | Low | PLAUSIBLE | `recovery_delivery_changes.py:adopt_due`, `_adopt_page` | Every poll restarts both families at the nil cursor, and the families share one 16-page budget, with inbox first. A row whose facts do not fit the closed types (`_adopted_state` is `None`) is skipped and stays in the page query forever. With 256 or more such inbox rows, every poll spends all 16 pages on them. Later inbox rows and every outbox row are then never adopted, so P1, P2 and D2 keep denying them with `journal_capture_pending`. | Fixed (decision 41). Each family keeps its own in-memory cursor, which moves past visited and skipped rows and wraps at the end. Each family gets half of the 16-page budget, and a custody failure resumes at the failing row. Tests: `test_adoption_progresses_past_many_unfit_rows_and_serves_both_families` (300 unfit rows), `test_adoption_resumes_at_the_row_where_custody_failed`, and the updated bound test (`tests/test_delivery_capture.py`). They fail when the old sweep is restored. |
| R-4 | Design risk | n/a | `recovery_delivery_changes.py` `RELAY_BYTES`, `save`; `store.py` `CONTROL_LIMIT`; v0081 immutable relays | Each relay permanently charges 32 KiB of control storage. Relays can never be deleted, and no refund path exists. `CONTROL_LIMIT` (124 MiB) holds about 3,968 relays in all, shared with the other capture families. That is roughly 2,000 events (V1+P2) or 1,300 outbox sends (D1+D2+D3) over the agent's lifetime before ordinary delivery is refused with `rate_limited`. `services.md` says only that storage charging bounds published relays. | Documented, charge unchanged (decision 42). The ticket 44, 46 and 47 families charge the same permanent 32 KiB. `docs/toolchain/services.md` gives the numbers and what is refused. Ticket 49 doesn't reclaim relay storage, so new [issue 62](../issues/62-capture-relay-storage-reclaim.md) (needs-triage) owns compaction and reclaim. |

## Checked and found sound

- **Intent before mutation.** `prepare_receipt` runs next to `prepare_records`
  in `_receive_event` and `_prepare_inbox`. `_reserve_enqueued` runs before P1.
  `_prepare_processing`, `_prepare_claim` and `_prepare_record` run before
  their updates, and P2/P3 reserve before `_mark_processed`. `_receive` and
  `_stage` refuse an ordinary row without a matching reservation
  (`_owned_delivery`, `journal_capture_pending`).
- **Atomic SQL and relay.** The relay is inserted in the owning transaction.
  The v0081 trigger pins `mutation_xid`, the enrolled digest and role, the
  change, subject, family and row against the capsule, and a set-once
  terminal.
- **Publication before acknowledgement or dependent use.** V1–V4 publish
  then call `require_published` before the 202. P1 publishes D1 and then P1
  before returning `True`. D2 publishes and calls `require_change(required=True)`
  before `transport`, and D3 publishes before returning. `resume_publication`
  runs before each claim or send (decision 30). Decision 37 runs under the
  storage lock that P1, P2 and P3 hold until commit, so it cannot race a
  release. The decision 36 gap is R-1.
- **Mandatory paths.** In `_receipt(safety=True)`, failures inside the
  savepoint fall back to `mark_record_gap` and `_retain_stop_gap`.
  `_expire_event` reads the head in a savepoint, and its relay and release
  run in a savepoint. A fallback to a gap rolls the release back
  (decision 25). `save`'s mandatory branch keeps the relay insert in its own
  savepoint. A `{}` stop response stays `journal_capture_pending`, never "not
  delivered".
- **Exact retry and restart keys.** Plans bind only the identity, `before`
  and `parentHash`. Holder, generation, clocks and counters live in `after`,
  so a retry by another coordinator reuses the same intent. D2 and D3 keys
  follow the SQL `attempt_generation`. The after-gap stop has its own key
  (decision 20).
- **Concurrency.** Duplicate receipts, duplicate stops and same-intent
  enqueues produce one relay (`_relay_exists`, dedup branches). D3 by a fenced
  holder is refused by the head, holder and attempt check and by the guarded
  `UPDATE`. The last publisher slot is serialized under the storage lock.
- **Quota owner binding** (accounting enrolled, first binding wins). V1–V3
  bind `receipt_id`, P1 `process-inbox`, P2 `goal-event-ingest`, and D2, D3,
  P3 and X1 bind the delivery intent through `bind_delivery_quota`. An
  unresolved mandatory change binds and charges nothing.
- **Gap bounds.** Unknown-subject V3 gaps lock the publisher row before
  `admit_principal_gap`. A gap on an existing row always commits. Ordinary
  work is refused at `MAX_PENDING_RELAYS`, and mandatory work never is.
- **Grants and backup.** Migration 0081 and the backup classification are
  sound. Runtime grants are `SELECT`/`INSERT` plus `UPDATE(terminal_receipt)`,
  and startup refuses `DELETE`, `UPDATE` or `TRUNCATE`. Every new table has a
  `TRUNCATE` trigger, and gaps and the enrollment refuse `UPDATE` and
  `DELETE`. `control-v81` classifies the three tables as local only and maps
  the catalog in `restore_records`.
- **Custodian and restore reader.** `_delivery_parent` requires a committed
  terminal of the same producer key, the same family and subject, and
  `after == before`. It checks at reserve and at commit (custodian), and at
  intent and terminal (reader). Delivery terminals fall through to
  `deferred` in the restore projection.
- **Adoption races (decision 21).** Adoption reserves without the storage
  lock. It then re-checks `_has_evidence` and re-reads the row
  `FOR UPDATE` under the lock. Owners insert rows and relays in one
  transaction, so uncommitted rows are never adopted.
- **No private data.** States are `extra="forbid"` and strict. Bodies,
  `statusPath`, DPoP and reasons are never read. Publisher strings are kept
  as SHA-256 only. Note: these digests are unsalted, so a low-entropy source
  or event ID can be guessed (accepted by decision 12).
- **Bounded scans.** Publication pages by ordinal (16 × 16). The decision 36
  and 37 probes are bounded by the unpublished relays and the gaps.
- **Authentication and authorization** are unchanged. Every pre-SQL
  reservation runs the caller's own guard.
- **Inactive capture.** `prepare`, `require_published`, `save` and the
  guards return early, and owners keep the legacy SQL (`test_*inactive*`).
