# Delivery producer matrix

Ticket [48](issues/48-recovery-delivery-capture.md) starts from `de6d05a` on
`develop`, which already contains tickets 41 to 47. It runs on branch
`claude/48-delivery-capture`. The [approved specification](../framework/spec.md)
(T7, O3, O6, H1, A06), the [source inventory](31-source-coverage.md) `delivery`
row and the [independent evidence ADR](../../docs/adr/0002-independent-recovery-evidence.md)
define the capture rules. This matrix is the frozen, finite scope of ticket 48.
New behaviour outside these rows needs a separate issue.

Every row uses the same ordering as tickets 44, 46 and 47. Custody holds an
independently durable intent before the owning SQL runs. The owning
transaction commits the change and an immutable relay together. A signed
terminal is published before acknowledgement (the returned receipt, a 202
response, a transport call) or dependent fresh use (processing, dispatch,
retry, deduplicated return, queue reuse). Mandatory restrictions (a requester
stop receipt, an expired event's disposition) still commit while custody is
down. They leave a sticky gap, so the pending proof stays visible.

Records keep typed IDs, receipt sequences, attempt and coordinator
generations, digests, closed states, queue deltas and original clocks only.
Message and event bodies, payload references, publisher-chosen source and
event identifiers (kept as SHA-256 only, decision 12), status paths,
credentials, DPoP proofs and free-text reasons stay in their protected owners.

**A missing receipt never proves non-delivery.** No row in this matrix turns
the absence of a receipt, a lost reply, a timeout, an invalid response, an
empty `{}` stop receipt, a gap or a removed payload into "not delivered",
"not processed" or a refund. Only a validated recipient `ApiReceipt` moves an
outbox intent to `recorded`, and only an owning local commit moves an inbox
receipt to `processed`. Everything else stays `pending` or `uncertain` and
keeps its queue reservation.

## Legend

**Rule.** `M` means mandatory: the change commits during custody outage with a
sticky gap. `O` means ordinary: without custody the change is refused, and the
legacy state stays as it was.

**Shape.** `ITR` is intent, then atomic SQL and relay, then terminal before
acknowledgement. `IGR` is the mandatory form: intent if custody is available,
atomic SQL and either relay or gap, then terminal when custody returns.
`guard` means no new record; the row is a dependent check over existing
records. `derived` means no new record; the fact follows from another
ticket's published record (decision 14).

**Proof.** Each row needs these cases, through the named public API, SDK, CLI
or installed compatibility seam, unless the row says otherwise:

- `N` normal behaviour, with publication before acknowledgement.
- `O` unavailable custody (ordinary rows are refused; mandatory rows commit a
  gap and dependents stay denied).
- `S` interruption before SQL, and after SQL but before terminal publication.
- `R` exact retry and restart reuse the same deterministic key, IDs and clocks.
- `C` a concurrent conflicting use gets one winner; the loser changes nothing.
- `L` source loss: historical publication from retained metadata never reruns
  a handler, re-sends a message, re-admits a receipt or releases a queue slot.

**Status.** `Finished` names what earlier tickets already capture (not redone).
`Missing` is the ticket 48 work.

## 1. Receive and inbox receipts

`DeliveryStore._receive` (`delivery.py:327`) is the one SQL owner of an inbox
receipt. In one transaction it locks `control.storage_usage`, checks the
identity, deduplicates on `(principal_id, channel, source_id, external_id)`,
binds the ticket 44 quota owner (`receipt_id`), increments
`control.delivery_usage.receipt_sequence`, charges storage (`store.charge`),
reserves one inbox slot (`reserve_queue`: `delivery_usage.inbox+1` and
`delivery_publishers.inbox+1`, except under `safety`), completes the ticket 41
first-bound `inbox` record, inserts `payload.deliveries` and `control.inbox`
(`pending`, or `processed` under `safety`) and notifies `mycelial_delivery`.
Its callers own the transaction and the acknowledgement.

| ID | Owner and transition | Rule, shape, scope | Guarded dependent uses | Finished | Missing | Proof specifics |
| --- | --- | --- | --- | --- | --- | --- |
| V1 | Event receipt. `delivery.py:DeliveryStore._receive_event` (owner `receive_event`, peer `receive_peer_event`) calls `_receive(channel="event")`. New row: `receipt_sequence+1`, storage charge, inbox slot +1, `inbox` `pending`, `history_delete_by` (bounded by `expiresAt`). | O, ITR, `delivery`+`accounting` | The 202 `EventReceipt` (owner `POST /v1/owner/agents/{id}/events`, peer `POST /v1/agents/{id}/events`, SDK and CLI), `ReassessmentStore.ingest` (P2/P3), `Coordinator.process_one` (P1), deduplicated return (V4). | Ticket 41 D12 first-bound `inbox` record: `prepare_records` before SQL, `complete_record` in SQL, `publish_records` and `require_record` before return ([history evidence](evidence/41/history-bound.md), `tests/integration/test_recovery_history_bound_postgres.py::test_inbox_outbox_actual_first_bounds_and_source_loss`). Ticket 44 Q1 storage quota under owner `receipt_id` ([44 matrix](44-accounting-matrix.md)). Ticket 42 peer membership `assert_current`. | Delivery capsule `receipt_recorded`: receipt ID, principal, channel, source and event ID digests, body digest, `receiptSequence`, `receivedAt`, `state=pending`, `historyDeleteBy`, queue delta `+1` for the publisher, the first-bound record ID and the quota change ID (decision 8). Intent reserved next to `prepare_records` (decision 7). | N (owner and peer, HTTP/SDK/CLI), O (refused, no inbox row, no slot), S (both cuts; the retry returns the same `receiptId`), R (same key `uuid5(receiptId,"receipt_recorded")`), C (two submissions of one event ID, and two different events for the last publisher slot: one winner), L (restore keeps the spent event identity and never re-admits it). |
| V2 | Work message receipt processed in the same transaction. `work.py:WorkStore._receipt` (non-safety) calls `_receive_work_message` → `_receive(channel="message")`, then sets `inbox.state='processed'` and releases the slot (`delivery_usage.inbox-1`, `delivery_publishers.inbox-1`). Callers: `WorkStore._receive` (`work.request`, with ticket 44 C1 and ticket 46 N3 capsules in the same transaction) and `_receive_input` (`task.input`). | O, ITR, `delivery`+`accounting` | The 202 `ApiReceipt` (`POST /v1/agents/{id}/messages`, peer SDK `WorkClient.deliver`), `WorkStore.process` (provider acceptance reads the inbox row at `work.py:1704`), deduplicated return (V4), `GET` receipts (V5). | Ticket 41 D12 first-bound `inbox` (`WorkStore._prepare_inbox`). Ticket 44 Q1 storage, C1 request reservation. Ticket 46 N3 initial decisions. The content proof (`content_reference_required`) and disclosure binding. | Delivery capsule `message_received`: receipt ID, principal, sender agent, `messageId`, kind, body digest, `recordedAt`, sequence, `state=processed`, net queue delta `0` (reserve and release in one transaction), first-bound and quota links. Intent reserved in `_prepare_inbox`. | N (`work.request` and `task.input` through the peer SDK), O (refused; no request, task input or receipt row), S, R (lost 202 reply: the same `receiptId` comes back), C (two deliveries of one `messageId`), L. |
| V3 | Requester stop receipt (`safety`). `WorkStore._stop_receipt` → `_receipt(safety=True)` from `_receive_cancel` and `_receive_withdrawal`. No queue slot, safety storage charge, `state='processed'`. When record capture is unavailable it already returns `{}` and marks a record gap with no inbox row. | M, IGR, `delivery` | The cancellation or withdrawal it accompanies (ticket 46 S2/N3, always committed), deduplicated return (V4). | Ticket 41 D12 record gap path (`mark_record_gap`). Ticket 46 S2 cancellation and N3 withdrawal tombstone, including decision 6 gap bounds. Ticket 44 Q1 safety charge. | Delivery capsule `stop_received` (same facts as V2, queue delta `0`, `safety=true`). During outage: a delivery gap keyed by the deterministic receipt ID, also when no inbox row is written (decision 6). An unknown-subject gap counts against the per-principal bound (decision 5). | N, O (stop commits, delivery gap recorded, the `{}` response is unchanged, dedup stays denied), S, R, C (a stop racing a request), L (the stop survives; the missing receipt is never read as "not delivered"). |
| V4 | Deduplicated redelivery. `DeliveryStore._receive` existing branch (409 on a digest conflict, else the original receipt, with `require_quota_publication`), `WorkStore._known_receipt` (historical receipt only) and the `recorded` check in `_receive_withdrawal`. | n/a, guard | Returning a historical receipt requires the subject's published V1/V2/V3 (or X1 adoption) terminal. A pending relay is published first (`publish_scope`); a gapped or unpublished subject returns `journal_capture_pending` and changes nothing. | 409 conflict rule and ticket 44 quota check exist. | The delivery terminal check on every dedup return. | N, O (pending proof denied, no new row), R (retry after publication returns the identical receipt), C (conflicting digest still 409), L. |
| V5 | Receipt reads and inbox checks. `DeliveryStore.read_owner_receipt` (`GET /v1/owner/agents/{id}/receipts/{commandId}`), `WorkStore.process` inbox lookup (`require_first_bound` at `work.py:1714`). | n/a, guard | Same terminal requirement as V4 before a receipt is shown or used for acceptance. | First-bound check (41) and the `journal_capture_pending` refusal when no inbox row exists under capture. | The delivery terminal check. | N, O (read denied while pending), L. |

`authority.py:AuthorityStore._record_event` (membership events) also advances
`receipt_sequence`, but writes `control.membership_events`, not the inbox.
It stays ticket 42's. Receipt sequences are therefore monotonic, not dense,
and no record chains them (decision 8).

## 2. Inbox processing

| ID | Owner and transition | Rule, shape, scope | Guarded dependent uses | Finished | Missing | Proof specifics |
| --- | --- | --- | --- | --- | --- | --- |
| P1 | `coordinator.py:DeliveryCoordinator.process_one`. Under the fenced lease and storage lock it claims the oldest eligible `pending` inbox row (`claim_generation`, `claim_until`), runs the installed handler SQL, enqueues at most 25 outbox intents (D1), re-fences, sets `processed` and releases the inbox slot (`_release`). One transaction. | O, ITR, `delivery`+`accounting` | Handler effects, D1 outbox intents, queue reuse, the next `process_one`. | Ticket 43 F3 fence and published lease ([43 matrix](43-fencing-matrix.md), `tests/integration/test_recovery_capture_postgres.py::test_pending_coordinator_publication_blocks_eligible_delivery_and_renewal`). Ticket 41 `require_record("inbox")` and `prepare_outgoing`/`publish_outgoing` first bounds. Ticket 44 quota owner `uuid5(receipt,"process-inbox")`. | Capsule `inbox_processed`: receipt ID, the V1 parent terminal hash, coordinator generation and holder, the outbox intent IDs and bindings it created, queue delta `-1`. The in-transaction claim gets no record (decision 9). Requires the V1 (or X1) terminal before claiming. | N, O (refused, the row stays `pending` and held), S (handler rollback leaves no claim; post-commit cut publishes before the next claim), R, C (two holders: the fence picks one), L (restore never reruns the handler). |
| P2 | `reassessment.py:ReassessmentStore.ingest`, non-expired branch. It requires the first bound, wakes subscribed goals (`goal_events`, `goal_evaluations`), binds quota owner `uuid5(receipt,"goal-event-ingest")`, sets `processed` and releases the inbox slot. | O, ITR, `delivery`+`accounting` | Goal evaluation wakes and planner use, queue reuse. | Ticket 41 first bound, ticket 44 Q1 and goal accounting on the owner ID. | Capsule `event_ingested`: receipt ID, V1 parent hash, woken goal and evaluation IDs (at most 64), queue delta `-1`. Requires the V1 terminal before routing. | N (owner event to an installed goal), O (refused, event stays pending), S, R, C (two runtimes: `SKIP LOCKED` picks one), L. |
| P3 | `ReassessmentStore.ingest`, expired branch: content removed, history bound or `expiresAt` elapsed. Sets `processed`, `disposition='expired_content'`, releases the slot, wakes nothing. | M, IGR, `delivery`+`accounting` | Queue reuse only after the terminal; the expiry denial itself applies immediately. | Ticket 41 history bound and `local_record_deadline`. | Capsule `event_expired` with the original `receivedAt`, `historyDeleteBy` and the bound that elapsed. A gap during outage. | N, O (commits with a gap; the slot is not reusable until publication), S, R, L (restore uses the captured bound, never a later clock). |
| P4 | `control.cleanup_expired_payloads` (`v0072_recovery_record_removal.py`) sets a still-pending event row to `processed`/`expired_content` and releases its slot inside retention cleanup. | n/a, derived | Restore and ticket 49 derive the disposition from the published ticket 41 `inbox` removal. | Ticket 41 D16 removal capture ([record-removal evidence](evidence/41/record-removal.md)). | No new record and no SQL change (decision 14). Tests assert the join input exists. | N, O (cleanup still succeeds; the removal publication stays pending), L. |

## 3. Coordinator outbox, claim and send

`process_one`, `enqueue` and `dispatch_one` are the documented compatibility
seam in `coordinator.py`. The production `server.py` loop calls
`coordinator.poll()` without a handler or transport, so today only tests and
the installed fixture drive them (decision 15). `enqueue` admits only
`work.withdraw` and `task.cancel`.

| ID | Owner and transition | Rule, shape, scope | Guarded dependent uses | Finished | Missing | Proof specifics |
| --- | --- | --- | --- | --- | --- | --- |
| D1 | `DeliveryCoordinator.enqueue` inside the P1 transaction. It checks the capture barrier for the current generation, deduplicates on `intent_id` (409 on a changed body or principal), binds quota owner `uuid5(intent,"outbox-enqueue")`, reserves one outbox slot, charges storage (2048 control bytes cover later claim and receipt metadata), completes the first-bound `outbox` record and inserts `payload.deliveries` and `control.outbox` (`pending`). | O, ITR, `delivery`+`accounting` | D2 selection, queue reuse. | Ticket 41 first-bound `outbox`, ticket 43 `require_capture_barrier`, ticket 44 Q1. | Capsule `intent_enqueued`: intent ID, principal, `messageId`, kind, recipient agent, body digest, `collectedAt`, `historyDeleteBy`, queue delta `+1`, the P1 change it belongs to. The intent is reserved by `prepare_outgoing`. | N, O (P1 refused as a whole), S, R (same `intent_id`), C (same intent from two handlers: one row), L. |
| D2 | `DeliveryCoordinator.dispatch_one` send claim. After live authority, policy and fence checks it sets `state='uncertain'`, `claim_generation`, `attempt_generation+1`, `claim_until`, `due_at` and commits before transport. This is the spent, possibly ambiguous send. | O, ITR, `delivery` | `transport(message)` runs only after the D2 terminal (and the existing `require_record`/`require_history`/fence checks). | Ticket 43 F3, ticket 42 `LiveAuthority.assert_current`, policy `assert_current`, ticket 41 first bound and history. | Capsule `send_claimed`: intent ID, attempt generation, coordinator generation and holder, `claimUntil`, the D1 parent hash or the previous attempt's terminal. Key `uuid5(intent,"send_claimed:<attempt>")`. | N, O (refused; no claim and no send), S (cut after the claim commit: no transport until publication), R, C (two holders: one claim), L (a restored claim never sends). |
| D3 | `dispatch_one` observed delivery. A validated `ApiReceipt` (`commandId`, `bodySha256`, `statusPath`, at most 1 KiB) sets `state='recorded'`, stores `receipt` and releases the outbox slot. | O, ITR, `delivery`+`accounting` | Queue reuse; the intent leaves D2 selection. | Fence before and after transport (43). | Capsule `send_recorded`: intent ID, attempt, D2 terminal hash, `receiptId`, `commandId`, `bodySha256`, `recordedAt`, queue delta `-1`. `statusPath` is checked and dropped (decision 10). | N, O (refused: the row stays `uncertain` and held; the receipt is not lost, a retry re-sends the same message and the recipient deduplicates it via V4), S, R, C (a fenced old holder's recorded update affects no row), L. |
| D4 | Lost reply, transport fault or invalid response in `dispatch_one`. No SQL: the row stays `uncertain` with its claim. After `claim_until` the next `dispatch_one` makes a new D2 for the same intent and message. | n/a, guard | A new D2 needs the previous D2 terminal. No path marks `recorded`, refunds the slot or treats the intent as undelivered without a validated receipt. | `tests/integration/test_delivery_postgres.py::test_unknown_send_response_stays_uncertain_across_restart`. | The guard and its proof cases. | N, O, R (restart keeps `uncertain` and the attempt count), L. |
| D5 | Lazy denials in `dispatch_one` and `process_one` selection: history bound elapsed, `retention_quarantine`, fence lost, `check_disk`. No SQL. | n/a, guard | An expired or quarantined intent stays `uncertain`/`pending` and held; retention cleanup (ticket 41) removes only its payload. | Existing selection predicates. | Proof cases only. | N and O; L uses the captured `historyDeleteBy`. |

## 4. Requester and disclosure delivery outcomes

These sends bypass the outbox. Tickets 45 and 46 already capture their
claims and intents. Ticket 48 adds no record for them (decision 11). Its
work here is the guards and installed cases.

| ID | Owner and transition | Rule, shape, scope | Guarded dependent uses | Finished | Missing | Proof specifics |
| --- | --- | --- | --- | --- | --- | --- |
| Q1 | `requester.py:WorkRequester._send` and `_dispatch_claimed`: the attempt claim, then `DisclosureBroker.dispatch` whose target calls `WorkClient.deliver(work.request, disclosure_receipt=...)`. The returned `ApiReceipt` is validated by `WorkClient` and then discarded. | n/a, guard | The HTTPS send needs the published N1 (46) and `requester_claim` (45 A8) terminals. `_dispatch_claimed` only resumes publication and never sends twice. | Ticket 46 N1 `dispatch_claimed`, ticket 45 A8 ([45 matrix](45-action-matrix.md), [46 matrix](46-child-matrix.md), `tests/test_child_capture_requester_resume.py`). | Tests: lost 202 reply and invalid response leave the attempt `uncertain` with the attempt spent; the provider's V2 receipt binds the same `messageSha256`. No resend (decision 18, resolving O-1). | N, O (no send while N1 is pending), S, R (no second send after restart), L. |
| Q2 | `disclosure_broker.py:DisclosureBroker.dispatch/_observe`: `disclosure_send_claimed` before I/O and `disclosure_send_observed` with `delivered`/`not_sent`/`unknown`. | n/a, guard | `delivered` means the local stream completed and the target returned. It is never recipient acceptance or execution. `not_sent` is local evidence only (transport never entered). | Ticket 45 A7 ([45 matrix](45-action-matrix.md), `tests/integration/test_recovery_disclosure_action_postgres.py`). | Tests that no delivery projection reads `unknown` as undelivered. | N, O, L. |
| Q3 | `delegation_tracker.py:DelegationTracker.reconcile`: `client.deliver(stopMessage)` (`work.withdraw`, then `task.cancel`). | n/a, guard | Send only after the N5 stop-intent terminal. The reply is not stored; the decision read (S1) settles the outcome. | Ticket 46 N5 and S1. | Tests: lost reply keeps `childState` unchanged; a resend uses the same persisted `messageId`, which the provider deduplicates (V4). | N, O, R, L. |
| Q4 | `goal_work.py:GoalWorkTracker._reconcile/_deliver`: root withdraw and cancel messages. | n/a, guard | Send only after the N4 terminal for the persisted message ID. | Ticket 46 N4 and S4. | Same tests as Q3 for the root. | N, O, R, L. |
| Q5 | Acknowledged outcome of direct sends (Q1, Q3, Q4). | n/a, guard | Absence of a stored acknowledgement stays `uncertain`; only the provider's later decision or task read resolves it. | — | No record (decision 11). | N and L. |

## 5. Pre-loss receipts, spent identities and ambiguous sends

| ID | Owner and transition | Rule, shape, scope | Guarded dependent uses | Finished | Missing | Proof specifics |
| --- | --- | --- | --- | --- | --- | --- |
| X1 | Adoption of rows committed before delivery enrollment: every `control.inbox` row and every `control.outbox` row that has no delivery change. A bounded sweep (decision 13) records `delivery_adopted` from the current SQL facts with `origin=pre_enrollment`. | O, ITR, `delivery`+`accounting` | P1/P2/P3, D2 and V4/V5 refuse an unadopted legacy row with `journal_capture_pending`. Adoption never changes SQL. | Ticket 41 first bounds for rows admitted after 41. | The sweep, its page bounds and the guard. | N (legacy pending event processed only after adoption), O, R (restart resumes with the same keys), C (two sweepers), L. |
| X2 | Spent delivery identities: inbox keys `(principal, channel, source, external)` and outbox `intent_id`/`messageId`. They are never deleted (cleanup nulls only `payload.deliveries.body`). | n/a, guard | The custodian and restore reader authenticate V/P/D/X records and count them deferred (decision 16). A restored identity is never re-admitted as new. | Ticket 41 D16 keeps control rows after payload removal. | Reader and custodian registration (WP0), tests. | N, L. |
| X3 | Pending and ambiguous outbox sends at source loss (D2 without D3). | n/a, guard | Restore keeps them `uncertain` and held; ticket 50 owns any re-dispatch. | — | Tests only. | L. |
| X4 | Ambiguous requester sends at source loss (N1 or A7 claim without a provider decision). | n/a, guard | They stay spent and `uncertain`; no resend (decision 18). | Tickets 45 and 46. | Tests only. | L. |
| X5 | Missing receipts: the `{}` stop response, a lost reply, a gap, a removed payload. | n/a, guard | No record, projection or counter derives non-delivery, non-processing or a refund from them. | — | A negative test per source of absence. | N, O, L. |

## Accounting coordination with ticket 44

- Ticket 44 owns numeric storage (`store.charge`) and publisher
  (`store.charge_publisher`) quota. Its Q1 owner IDs stay unchanged:
  `receipt_id` (V1–V3), `uuid5(receipt,"process-inbox")` (P1),
  `uuid5(intent,"outbox-enqueue")` (D1) and `uuid5(receipt,"goal-event-ingest")`
  (P2). `store.charge_publisher` is not used by any delivery path.
- Ticket 48 owns the delivery queue counters: `control.delivery_usage.inbox`,
  `.outbox` and `control.delivery_publishers.inbox`, `.outbox` (the
  "queue/publisher charges"). Each delivery capsule records its own signed
  delta (`+1`, `-1` or `0`) for the principal. It records the counters it
  observed under the storage lock but does not chain them between records,
  as in ticket 47 decision 52.
- When a delivery transaction also charges storage, the capsule names the
  ticket 44 quota change ID (`quota_change_id(owner, instance, "storage",
  instance)`). Acknowledgement and dependent use require both terminals.
  Mandatory V3/P3 use the safety charge, which records a quota gap when
  accounting custody is down, as in ticket 47 decision 54.
- Releases (P1, P2, P3, D3, V2) change no storage bytes, so they have no quota
  relay. Corrected by decision 40: the release itself still moves no bytes,
  but the transaction's own relay charge (`RELAY_BYTES`) commits a ticket 44
  storage change, and the capsule names it. A failed, lost or uncertain send
  never refunds a queue slot or quota (X5, spec A56).

## Finished evidence retained, not redone

- Ticket 41 D12 first-bound `inbox`/`outbox` history records and D16 removal:
  `recovery_records.py`, `recovery_first_bound.py`, migrations `v0068`,
  `v0072`; [history-bound](evidence/41/history-bound.md),
  [record-removal](evidence/41/record-removal.md),
  `tests/integration/test_recovery_history_bound_postgres.py`.
- Ticket 43 F1–F3 coordinator acquisition, renewal and fence, including the
  capture barrier in `enqueue`: `recovery_capture.py`,
  [43 matrix](43-fencing-matrix.md), [43 validation](43-validation.md).
- Ticket 44 Q1 storage quota owners in `_receive`, `process_one`, `enqueue`
  and `ingest`: `recovery_quota_accounting.py`, [44 matrix](44-accounting-matrix.md).
- Ticket 45 A7 disclosure send claim and observation, A8 requester claim:
  `recovery_disclosure_changes.py`, `recovery_action_changes.py`,
  [45 matrix](45-action-matrix.md).
- Ticket 46 N1, N3, N4, N5, S1, S4: `recovery_child_changes.py`,
  [46 matrix](46-child-matrix.md).
- Existing delivery behaviour tests: `tests/integration/test_delivery_postgres.py`.

## Out of scope

- Ticket 49 owns epoch qualification, latest-state replay of the new kinds,
  queue-counter reconciliation and closing gaps. Ticket 50 owns positive
  re-enablement and any re-dispatch of restored sends.
- Ticket 42 owns membership event receipts (`control.membership_events`).
- Wiring a production handler or transport into `coordinator.poll` is new
  behaviour and needs its own issue (decision 15).
- `delivery` stays uncovered, `coverageScopes` stays empty and restored work
  stays quarantined.

## Implementation decisions

Recorded under the user's direction to proceed with the recommended option.
Each is marked recommended with its reason.

1. Recommended: add a generic `DeliveryCapture` in a new
   `recovery_delivery_changes.py` with closed state kinds in a new
   `recovery_delivery_change_types.py`, mirroring `ChildCapture` and
   `SessionCapture`. It is wired as `store.delivery_changes`, because
   `delivery` already names `DeliveryStore` in callers. Reason: tickets
   44–47 use this shape, and it gives mandatory rows a sticky gap.
2. Recommended: sign with the existing `recovery_journal_profile`. A v0081
   enrollment table pins its digest, role and uid, as in ticket 46 decision 1.
   Capture stays active once enrolled or once a delivery gap exists. Reason:
   owner events reach agents that have no work profile, so ticket 47's
   `require_work_profile` activation does not fit.
3. Recommended: one migration, `v0081_delivery_changes`, with backup
   `control_backup_v81.py` (`control-v81`). It adds
   `recovery_delivery_changes`, `recovery_delivery_gaps` and
   `recovery_delivery_enrollment`, with immutability triggers. It changes no
   `inbox`, `outbox`, `delivery_usage` or `delivery_publishers` column.
   Renumber at merge if another migration lands first.
4. Recommended: two families: `inbox` (subject `receipt_id`) and `outbox`
   (subject `intent_id`). Operations: `receipt_recorded` (V1),
   `message_received` (V2), `stop_received` (V3), `inbox_processed` (P1),
   `event_ingested` (P2), `event_expired` (P3), `intent_enqueued` (D1),
   `send_claimed` (D2), `send_recorded` (D3) and `delivery_adopted` (X1).
5. Recommended: V3 and P3 are mandatory; everything else is ordinary.
   Mandatory changes on an existing subject always commit and record their
   gap, even past `MAX_GAPS` (4,096). `MAX_PENDING_RELAYS` (4,096) refuses only
   ordinary changes. A V3 gap with no inbox row and no existing request or
   task also counts against `MAX_PRINCIPAL_GAPS` (64) for that principal; over
   either bound it is refused with `journal_capacity_exceeded` (429) and rolls
   back, as in ticket 46 decision 6. Reason: a peer cannot exhaust gaps
   during an outage, and a stop on real work is never refused.
6. Recommended: gaps are sticky until ticket 49. Dependents of a gapped
   subject deny with `journal_capture_pending`. A later redelivery of a
   gapped stop message re-applies the stop idempotently, and if no inbox row
   exists it records an ordinary `stop_received` whose plan names the gap.
   Deduplicated return then needs that later terminal, not gap closure.
   Reason: the gap stays as evidence that the first stop had no receipt.
7. Recommended: the delivery intent is reserved at the existing pre-SQL
   reservation points for the same identity: next to `prepare_records` in
   `_receive_event`, in `WorkStore._prepare_inbox`, and in
   `DeliveryCoordinator.prepare_outgoing`. `_receive` and `enqueue` only call
   `save` in the owning transaction. An ordinary `_receive` without a
   reserved intent is refused; a safety one records a gap. Reason: no new
   network round trip, and the key is already deterministic.
8. Recommended: queue counters are delivery facts with scopes
   `delivery`+`accounting`; storage bytes stay ticket 44 relays with
   unchanged owner IDs; each capsule names its quota change ID; receipt
   sequences and aggregate counters are observed but not chained. Reason: no
   double counting, and exact retries survive counters moved by other work
   (ticket 47 decision 52).
9. Recommended: the in-transaction inbox claim of `process_one`
   (`claim_generation`, `claim_until`) and `ingest`'s `SKIP LOCKED` get no
   record. Reason: they commit or roll back with `processed`, so nothing
   durable exists without the P1/P2 change.
10. Recommended: D3 binds the D2 terminal hash and the validated
    `ApiReceipt`'s `receiptId`, `commandId`, `bodySha256` and `recordedAt`.
    `statusPath` is validated and dropped. A retry after D4 is a new D2 with
    the next attempt, which requires the previous D2 terminal. Reason: the
    path is derivable, and re-sending the same message is the existing
    behaviour, deduplicated by the recipient.
11. Recommended: direct peer sends (Q1, Q3, Q4) get no new acknowledgement
    record. Reason: no SQL stores the reply today, its loss is conservative
    (the outcome stays `uncertain` until a provider read), the claims and
    intents are already captured by tickets 45 and 46, and a record would add
    a custody round trip after every send (ticket 47 decision 9 precedent).
    Retaining acknowledged receipts would be new behaviour for a separate
    issue.
12. Recommended: publisher-chosen strings (event `sourceId`, `eventId`,
    `typeRef` name and version) are recorded only as SHA-256 digests. UUIDs
    (`receiptId`, `messageId`, `intentId`, agents) are kept. Bodies, payload
    references, `statusPath`, reasons and DPoP material are never recorded.
    Reason: journals must not hold arbitrary external text (AGENTS.md, spec).
13. Recommended: X1 adoption runs from the server loop in pages of at most
    16 rows per transaction and 16 pages per poll, ordered by subject, with
    key `uuid5(subject,"adopted")`. It records the current SQL facts with
    `origin=pre_enrollment` and claims no original-time custody. Reason:
    without it every legacy pending row would be stranded by the new guards,
    and bounded pages keep lock holds short (ticket 47 decision 7).
14. Recommended: P4 (retention cleanup's `expired_content` disposition) adds
    no record and no SQL change. Ticket 49 derives it from the published
    ticket 41 `inbox` removal. Reason: cleanup must never wait for custody,
    and the SQL function's effect on a pending event row is deterministic.
15. Recommended: capture `process_one`, `enqueue` and `dispatch_one` at their
    owner even though production `poll` installs no handler or transport.
    Installed cases run them in the service container through a new driver
    `tools/recovery_delivery_fixture.py` (ticket 47 decision 51 shape).
    Reason: they are the documented compatibility seam; wiring production
    callers would be new behaviour.
16. Recommended: the custodian and restore reader authenticate the new kinds
    (signature, closed typing, parent link) and count them as deferred. They
    never project them positively. Reason: latest-state joins are ticket 49's
    (ticket 47 decision 13).
17. Recommended: change keys are `uuid5(subject, operation)` for one-shot
    operations and `uuid5(intent, f"{operation}:{attempt}")` for D2/D3. An
    exact retry after interrupted SQL re-reserves the identical plan and
    commits fresh receipt clocks and sequence, because those were never
    committed or observed (ticket 47 decision 22). Reason: stable identity
    without a permanent conflict.
18. Decided by the user, resolving O-1: ticket 48 does not resume a claimed
    but unsent requester `work.request`. The fail-closed behaviour of ticket
    45 A8 and ticket 46 N1 stays; Q1/X4 test it. Any automatic resend needs a
    separate issue.

Decisions 19 to 24 were taken while implementing WP0. Each is the safer
option, recorded under the same direction.

19. Recommended: relay and gap rows also store `row_id`, the SQL owning-row
    key (`inbox.receipt_id` or `outbox.intent_id`), checked by the relay
    trigger against the capsule. The journal subject is `row_id` when it is a
    UUIDv4 (every receipt ID) and otherwise a deterministic UUIDv5 digest
    re-shaped as v4 (`delivery_subject`), because installed handlers may
    choose any UUID version for an outbox `intent_id` and journal entities
    accept v4 only. Reason: guards and the adoption sweep join the inbox and
    outbox by index without deriving keys, and no intent is refused.
20. Recommended: the ordinary stop receipt recorded after a V3 gap
    (decision 6) uses key `uuid5(receipt, "stop_received:after_gap")` and
    names the gap's first change key as `afterGapChangeId`. It is accepted
    only on a gapped row with no relay. `require_published` accepts a gap
    only when the row's latest published relay names it. Reason: the gapped
    change may already hold a reserved intent under the decision 17 key, so
    reusing it would be a permanent custody conflict.
21. Recommended: an X1 adoption plan binds only the row identity (no
    proposal). Its intent is reserved in a short transaction without the
    storage lock; the page's relays are then written in one transaction
    under the storage lock, re-checking that the row still has no relay or
    gap, so two sweepers record one adoption. A fact SQL no longer holds (a
    removed body's message kind, ID or recipient, a legacy `collected_at`,
    the claim holder) stays `null`, and a row whose facts do not fit the
    closed types is skipped and stays denied. Reason: no custody round trip
    under the global storage lock, and adoption never guesses a fact.
22. Recommended: gaps and the enrollment are immutable by trigger, every new
    table refuses `TRUNCATE`, and startup refuses a runtime role holding
    `DELETE`, `UPDATE` (other than `terminal_receipt`) or `TRUNCATE` on them.
    Startup checks the table-level grant and the column-level grant of every
    column (`pg_attribute`) of the three tables; the relay's
    `terminal_receipt` is the only `UPDATE` allowed (Standards/Spec review
    S-5, 2026-11-23; the first probe checked only `capsule`).
    Reason: least privilege plus defence in depth against a mis-granted role.
23. Recommended: an ordinary change with a `before` state must extend the
    row's published head (`before` equal to its recorded `after`,
    `parentHash` its terminal hash), or `prepare` refuses with
    `journal_conflict`. The custodian and the restore reader check the same
    link against the committed parent of the same producer and row.
    Reason: a stale or forged chain never reaches custody or restore.
24. Recommended: a mandatory change (V3 on an existing row, P3) whose row has
    no published head (unadopted, pending or gapped) cannot name a parent,
    so its owner records only the gap (`retain_gap`) and commits. The
    adoption sweep skips gapped rows. Reason: the restriction always
    commits, and the missing proof stays visible until ticket 49.

Decisions 25 to 38 were taken while implementing WP1 to WP3 and during
their integration. Each is the safer option, recorded under the same
direction. WP4 took no decision.

25. Recommended (WP3): a P3 expiry that commits only a gap (custody
    unavailable, no published head, or a relay that fell back to a gap)
    keeps the inbox slot held: the release is rolled back with the relay's
    savepoint and only the gap commits. Ticket 49 reconciles the counter when
    it closes the gap. Reason: releasing without a terminal lets queue reuse
    run ahead of the missing proof, and a held slot only costs capacity.
26. Recommended (WP3), corrected by decision 40: P2 names the ticket 44
    storage change of its ingest owner `uuid5(receipt, "goal-event-ingest")`,
    to which the relay's own charge is bound. P3 charges no owner of its own,
    but its relay's safety charge is bound to the delivery intent
    (`bind_delivery_quota`) and so commits a storage change whenever
    accounting is enrolled; `save` names that change (decision 40), and P3
    names `null` only without accounting or when no owner could be bound.
    Reason: a record never names a quota change that its transaction did not
    own, and the P2 link is deterministic for restore.
27. Recommended (WP2): the P1 capsule lists only the outbox intents its own
    transaction created (and their bindings), never intents that already
    existed. Reason: a retry or concurrent winner cannot claim another
    transaction's enqueue, and D1 stays the single owner of each intent.
28. Recommended (WP2), corrected by decision 40: coordinator capsules name
    as `quotaChangeId` the storage change actually committed by the owning
    transaction (`QuotaCaptureTransaction.storage_change_id`, first-wins).
    P1 and D1 read it when the state is built; D2 and D3 charge nothing
    before their relay, but the relay's own `RELAY_BYTES` charge is bound to
    the delivery intent and commits a change, which `save` names
    (decision 40). Reason: the record names the real change, never a derived
    identity that might not exist.
29. Recommended (WP2): D1 intents reserved by `prepare_outgoing` are held in
    memory on the coordinator instance until the P1 transaction saves them,
    and are dropped on every exit. Reason: no new table or custody round trip
    under the storage lock; an exact retry re-reserves the identical intent
    (decision 17).
30. Recommended (WP2): `process_one` and `dispatch_one` call
    `resume_publication` first and refuse while one of the coordinator's own
    relays cannot be published. Reason: a source exit between commit and
    terminal never lets the next claim or send run ahead of the proof.
31. Recommended (WP2): head-of-line blocking is fail-closed. An oldest inbox
    row whose V1 (or X1) terminal is unpublished blocks `process_one` for the
    queue, and a stuck own relay blocks the coordinator until it publishes.
    Reason: skipping the row would reorder processing past missing proof;
    the publication poll and the adoption sweep clear the block once custody
    returns, and a gap stays visible until ticket 49.
32. Recommended (WP1): the owning receive paths take the reserved intent as
    a `delivery=` keyword plumbed from the pre-SQL reservation to the owning
    transaction, and `WorkStore.receive` publishes and requires the receipt's
    terminal before it returns the 202. Reason: the acknowledgement is never
    sent before the proof, and no owner reserves inside its SQL transaction.
33. Recommended (WP1): a stop received during a custody outage on a row that
    has an inbox receipt commits with a gap, and a later redelivery of that
    stop stays denied on dedup until ticket 49 closes the gap. The after-gap
    receipt of decision 20 applies only to a gap whose stop left no inbox
    row, because a redelivery of an existing row reserves nothing (V4).
    Reason: a dedup return never reports a receipt whose proof is missing.
34. Recommended (WP1): gaps of stops whose subject is unknown (no inbox row,
    request or task) serialize on the principal's `delivery_publishers` row
    before `admit_principal_gap` counts them, so one principal never exceeds
    `MAX_PRINCIPAL_GAPS`. The global `MAX_GAPS` check is not serialized
    across principals; its overshoot is bounded by the number of principals
    admitting concurrently, each still capped. Reason: a global lock would
    serialize every stop; the per-principal bound is exact.
35. Recommended (WP1): a safety (stop) redelivery is not checked inside its
    savepoint; it relies on the post-commit `require_published` before the
    receipt is returned. Reason: an in-savepoint refusal would be mistaken
    for a custody outage and record a spurious gap.
36. Recommended (integration, WP3 follow-up): a tick, an outcome check or a
    planning retry uses an evaluation only after every event that woke it has
    its P2 terminal. `_require_woken_delivery` denies with
    `journal_capture_pending` while any `goal_events` receipt of the
    evaluation has an unpublished inbox relay or an inbox gap. It is one
    indexed probe over the bounded unpublished relays and gaps, never a scan
    or a truncated list of the evaluation's events. A receipt without any
    relay was ingested while capture was inactive (an active P2 always
    commits its relay or rolls back), and a published terminal was
    authenticated by `publish` and cannot be changed afterwards. Reason: the
    woken evaluation is dependent fresh use of the P2 change.
37. Recommended (integration, WP3 follow-up): a new inbox reservation (V1,
    V2) is refused with `journal_capture_pending` while the same publisher
    has an unpublished slot release (an inbox relay with queue delta `-1`:
    P1, P2 or P3). The check runs under the storage lock that every releasing
    owner holds, and the exact retry reuses its intent. Gaps never release a
    slot (decision 25), so only pending relays block, and only until the
    publication poll runs. The coordinator's own outbox reuse is already
    ordered by decision 30. Reason: a freed slot is never reused before the
    release is proven, so queue facts never run ahead of the proof.
38. Recommended (integration, WP0 check): no change to the mandatory `save`
    fallback. When the relay insert or its safety charge fails inside the
    savepoint, the Python `QuotaCaptureTransaction` keeps the storage change
    `charge(safety=True)` prepared, but that change only holds the `before`
    totals read before the rolled-back update and an independently reserved
    intent. At commit `QuotaCaptureTransaction.save` computes the recorded
    delta from the SQL counters, so it records exactly the transaction's
    real net charge (including the relays it writes), never the rolled-back
    bytes, and the reserved intent is committed rather than orphaned. If
    nothing else changed, the totals equal `before` and no accounting gap is
    invented. A capsule that names this change as `quotaChangeId` therefore
    names a change that commits (or, without custody, a visible accounting
    gap). Reason: undoing the Python state would orphan a reserved custody
    intent and hide real bytes.

Decisions 39–42 resolve the independent code review
([48-code-review.md](reviews/48-code-review.md), R-1 to R-4). Each is the
safer option, under the same direction.

39. Recommended (review R-1): the decision 36 check is atomic with its use.
    `_require_woken_delivery` takes the storage lock and then the
    evaluation's row lock (`FOR NO KEY UPDATE`, the lock the tick's
    `SET holder` already takes) before its query, and holds both until the
    caller's transaction ends. P2 links an event only while it holds the
    storage lock (its charge precedes the `goal_events` insert), and it
    re-reads the evaluation under that lock and refuses
    (`journal_capture_pending`, the event stays pending and held) when the
    evaluation is no longer `pending`. So a P2 that committed first is seen
    by the check, a later P2 waits and never links an evaluation that a tick
    claimed or finished, and an `evaluating` or `done` evaluation has a fixed
    set of waking events for `_plan_evaluation` and `_retry_planning`. Both
    sides take the storage lock before the evaluation, the global order, so
    the new lock adds no deadlock cycle. The outcome path's own guard is
    atomic in its transaction. The outcome check that follows reads goal
    facts, not the woken events, and runs in `goal_outcomes`, so it is not
    re-guarded. The evaluation it names is claimed only by `_tick`, which
    re-checks atomically before any claim, outcome or plan. Inactive capture
    keeps the legacy path. Reason: lock before check, never check then use,
    and no edit outside ticket 48 files.
40. Recommended (review R-2): `DeliveryCapture.save` names the ticket 44
    storage change in every relay capsule when accounting is enrolled. After
    the relay's `RELAY_BYTES` charge, it reads the transaction's first-wins
    storage change. It fills `quotaChangeId` when the state names none (D2,
    D3, P3, and P1 or X1 with no earlier charge), keeps an equal one, and
    refuses (`journal_invalid_request`) a different one. The filled state is
    validated again against the plan. Without accounting, or for a mandatory
    change with no bindable owner, it stays `null`. This corrects decisions 26
    and 28. Reason: every delivery transaction that writes a relay commits a
    storage change, and the capsule must name the change its transaction
    actually commits (accounting coordination rule).
41. Recommended (review R-3): X1 adoption keeps an in-memory cursor per
    family on the `DeliveryCapture` instance and gives each family half of
    `MAX_ADOPTION_PAGES` per poll (8 pages of 16 rows). The cursor moves
    past every visited row, including unfit rows that `_adopted_state`
    skips, and wraps to the start when a family's scan ends. A custody
    failure stops that family's sweep at the last visited row, so no row is
    passed over. A restart starts again at the beginning and still
    progresses. Reason: a bounded sweep must progress past rows it cannot
    adopt, and the inbox must never starve the outbox. A persistent cursor
    would add a table for no safety gain, because adoption is idempotent and
    re-checked under the storage lock (decision 21).
42. Recommended (review R-4, no code change): the relay charge stays 32 KiB
    and permanent, as in the ticket 44, 46 and 47 families. `services.md`
    documents the bound: about 3,968 relays under the 124 MiB `CONTROL_LIMIT`,
    shared by all control records, which is about 990 events or 660 outbox
    sends with accounting enrolled. Past it, ordinary changes are refused
    with `rate_limited` (429), and mandatory V3/P3 use the 4 MiB safety
    reserve and then commit with gaps. Ticket 49 does not reclaim relay
    storage, so [issue 62](issues/62-capture-relay-storage-reclaim.md)
    (needs-triage) owns compaction and reclaim. Reason: changing the charge
    would weaken the storage bound on published relays, and reclaiming needs
    a design that keeps restore fail-closed.
43. Decided by the coordinator under the user's "go with your
    recommendation" rule (Standards/Spec review S-2, 2026-11-23): ticket 48
    adds no per-publisher bound on relay bytes. Relays stay charged to the
    shared control budget (`charge`, never `charge_publisher`). Known risk:
    an authenticated peer within its delivery limits can exhaust the shared
    control budget permanently and block ordinary work for every principal,
    the owner included. Issue 62 records the risk and the full list of
    relay families. Issue 62, or a per-publisher bound it designs, must be
    resolved before tickets 37 (hostile input and isolation), 38 (50-agent
    workload) and 39 (two-hour soak) can pass. `services.md` documents the
    risk. Reason: a per-publisher bound changes the frozen design and every
    other relay family shares the same charge, so it belongs in the reclaim
    design rather than in one family.
44. Decided by the coordinator under the user's "go with your
    recommendation" rule (installed finding D-1, 2026-11-23): a V3 stop
    committed during a custody outage also marks the ticket 41 sticky record
    gap (`retention_health.capture_gap`, `mark_record_gap`). While that gap
    stands, every first-bound capture is refused, so a redelivery of the
    gapped stop is refused 503 (`journal_capture_pending`) and stays
    retryable until ticket 49 closes the gap. The stop effect is already
    committed, no receipt is invented, and the delivery gap stays as
    evidence. Ticket 48 does not bypass or clear the ticket 41 gap. The
    after-gap receipt of decision 20 therefore applies only when the record
    capture succeeds and only the delivery capture failed, or after ticket 49
    has cleared the record gap. Known risk, as in Phase A: the requester's
    `WorkClient` retries the stop until then. Reason: clearing or bypassing
    the ticket 41 gap weakens an existing fail-closed guard, and only ticket
    49 may resolve gaps.

### Resolved decision for the user

- **O-1 (resolved by decision 18).** Ticket 46 N1 hands
  "resuming a claimed but unsent request" to ticket 48. Any automatic resend
  of a claimed `work.request` relaxes ticket 45 A8 and ticket 46 N1 ("an
  uncertain spent claim cannot issue another dispatch"; "the attempt is spent
  and stays `uncertain` although nothing was sent"). The user chose to keep
  the current fail-closed behaviour: no resend, and Q1/X4 test that. A resend
  capability needs its own issue.

### Known risk (unchanged behaviour)

- Under custody outage a stop message returns `{}` instead of an `ApiReceipt`
  (V3 gap path). `WorkClient.deliver` rejects it as
  `invalid_service_response`, so the requester's stop reconciliation retries
  until custody returns. Ticket 48 keeps this; it never treats the `{}` as a
  denial of delivery.

## Work packages

WP0 must land first. WP1–WP4 can then run in parallel. Only WP0 adds a
migration, record kinds or custodian rules.

| WP | Rows | Files (exclusive) | Conflicts |
| --- | --- | --- | --- |
| WP0 foundation | Types for every operation; `DeliveryCapture` (`active`, `prepare`, `save`, `publish`, `publish_scope`, `publish_due`, `require`, `require_change`, `latest_state`, `retain_gap`, queue-delta helper); X1 adoption sweep; X2 custodian and reader registration; migration v0081 and backup v81; operator grants; `store.delivery_changes` wiring; server loop hook for `publish_due` and adoption; unit tests | new `recovery_delivery_change_types.py`, new `recovery_delivery_changes.py`, new `migrations/versions/v0081_delivery_changes.py`, new `control_backup_v81.py`, `recovery_journal.py`, `recovery_journal_custodian.py`, `restore_journal.py`, `operator.py`, `store.py`, `server.py`, new `tests/test_delivery_capture.py` | All later packages depend on it. |
| WP1 receive | V1–V5, X5 (receipt part) | `delivery.py`, `work.py` (only `_receipt`, `_stop_receipt`, `_known_receipt`, `_prepare_inbox`, the `_receive_withdrawal` recorded branch and the inbox check in `process`), new `tests/test_delivery_capture_receive.py`, new `tests/integration/test_recovery_delivery_receive_postgres.py` | None beyond WP0. |
| WP2 coordinator | P1, D1–D5, X3 | `coordinator.py`, new `tools/recovery_delivery_fixture.py`, new `tests/test_delivery_capture_coordinator.py`, new `tests/integration/test_recovery_delivery_coordinator_postgres.py` | None beyond WP0. It calls the WP0 queue helper and does not edit `delivery.py`. |
| WP3 event ingest | P2, P3, P4 | `reassessment.py` (`ingest` only), new `tests/test_delivery_capture_ingest.py`, new `tests/integration/test_recovery_delivery_ingest_postgres.py` | None beyond WP0. P4 is tests only. |
| WP4 requester and disclosure | Q1–Q5, X4, X5 (send part) | Tests only: new `tests/test_delivery_capture_requester.py`, new `tests/integration/test_recovery_delivery_requester_postgres.py`. `requester.py`, `goal_work.py` and `delegation_tracker.py` change only if a test exposes a guard gap, and then only by WP4. `disclosure_broker.py` stays ticket 45's and is not edited. | None. |

## Installed PostgreSQL cases

Gated by `MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1`, run locally on the
Linux compatibility VM as in tickets 46 and 47. Each case uses the public
API, SDK or CLI, or the WP2 driver for the coordinator seam.

The cases live in:

- V1–V5, X5 (receipt part): `tests/integration/test_recovery_delivery_receive_postgres.py`
- P1, D1–D5, X3: `tests/integration/test_recovery_delivery_coordinator_postgres.py`
  (driver `tools/recovery_delivery_fixture.py`)
- P2–P4: `tests/integration/test_recovery_delivery_ingest_postgres.py`
- Q1–Q5, X4, X5 (send part): `tests/integration/test_recovery_delivery_requester_postgres.py`

WP4 covers these Q rows with unit tests only (`tests/test_delivery_capture_requester.py`),
because they need fixtures that do not exist yet: the installed stop-send
lost reply (Q3/Q4) needs a server-side fault seam, and the installed Q2
deletion report and the X4 restore case need their own fixtures. They are
listed as not done in the [validation record](48-validation.md).

Every existing installed harness whose journal-profile agent receives
messages or events or runs the coordinator registers the `accounting` and
`delivery` producer scopes, because ticket 48 captures those changes.

| Row | Installed cases |
| --- | --- |
| V1 | owner event normal (HTTP, SDK, CLI) with terminal before 202; peer event normal; custody down refuses with no row and no slot; source exit after SQL then retry returns the same receipt; concurrent last publisher slot; source-volume loss keeps the spent identity |
| V2 | `work.request` normal with ticket 44 C1 in the same transaction; `task.input` normal; custody down refuses; lost 202 reply then retry; duplicate `messageId` race |
| V3 | `work.withdraw` and `task.cancel` during custody outage commit with a gap and dedup denied; same after custody returns records the later receipt; per-principal gap bound returns 429 for unknown subjects |
| V4–V5 | dedup while pending publishes first then returns; conflicting digest 409; owner receipt read denied while pending |
| P1 | fixture `process_one` normal with two outbox intents; custody down leaves the row pending; source exit before terminal then no second handler run; two holders |
| P2–P3 | event ingest normal; custody down refuses ingest; expired event commits with a gap and the slot stays held until publication |
| P4 | cleanup of a pending expired event with custody down still removes the payload; removal publication joins after custody returns |
| D1–D3 | fixture enqueue and dispatch normal; source exit after the claim and before its terminal sends nothing; lost reply leaves `uncertain`; retry records once; fenced old holder cannot record |
| D4–D5 | restart keeps `uncertain` and attempt count; expired or quarantined intent is never selected |
| Q1–Q5 | requester lost 202 reply leaves a spent `uncertain` attempt with no second send; stop send lost reply keeps the child state; disclosure `unknown` stays `unknown` |
| X1 | legacy pending event and outbox row adopted then processed and dispatched; restart in the middle of a sweep |
| X2–X5 | source-volume loss: restore reader authenticates the delivery chain and counts it deferred; no re-admission, no re-send, no refund |

## Exit

Every scope stays uncovered. `coverageScopes` stays empty and restored work
stays quarantined.
