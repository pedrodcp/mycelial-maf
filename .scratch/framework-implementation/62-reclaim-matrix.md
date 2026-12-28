# Relay reclaim matrix

Ticket [62](issues/62-capture-relay-storage-reclaim.md) starts from `a016ab0`
on branch `claude/62-relay-reclaim`. This file is Phase A. It answers
acceptance criterion 1 and designs the reclaim. It changes no code. The triage
decisions in the issue (publisher charge, delete once custody holds the
terminal, blocker of 37, 38 and 39) are the input. The format follows the
[delivery matrix](48-delivery-matrix.md).

All line numbers are at `a016ab0`. Paths without a directory are in
`src/mycelial/services/`.

## Result in short

- **Restore and backup never need a local relay.** No restore module reads a
  relay table. No control backup exports a relay table. The custodian holds
  the full signed capsule of every terminal. This is true for all 23 families
  in the Scope table and for the 7 extra families found by grep. One table
  outside the relay families, `recovery_retention_records` (ticket 41 first
  bounds), is read by the backup export guard. It is not reclaimed.
- **Live guards do need local relays.** Every family has at least one live
  guard that reads a published relay row. Some read the latest row (a head).
  Some walk a chain from its root. Some read "no relay" as "legacy, not
  captured" and then skip a check. Deleting a published relay without a
  retained form would make some guards deny forever and make others fail
  open. So every family is **DEPENDS** under the rule of this ticket. Each
  needs a retained form (section 3) before its relays can be deleted.
- The recommended design keeps one bounded retained row per open subject and
  one 2 KiB signed tombstone per closed subject. It deletes every other
  published relay through one SECURITY DEFINER function. It refunds the bytes
  with ticket 44 accounting.

## Approval (2026-12-28)

The user chose **"Approve the full design"** on a decision card. The card named
these points, and they are approved: delete only after custody confirms the
copy; keep the head relay of each open subject; keep a 2 KiB signed tombstone
for each closed subject with no end date (Q2); charge the publisher only for
relays that a peer caused, and the shared budget for the rest (Q1); keep
collection relays until the content is removed (S3, Q7); do not reclaim X4, X5,
X6 and X7 (S5, S6, Q6).

The other recommendations (S1, S2, S4, Q3, Q4, Q5) are part of the approved
design but were not spelled out on the card. Phase B may start. Line numbers in
this file are at `a016ab0`; ticket 60 later changed `cancellation.py`,
`delegation_tracker.py` and `recovery_child_changes.py`. Its remembered
delegation proofs must keep passing when the head relay is retained, and must
read a tombstone when it is not. Confirm each cited reader again before the
deletion code of its family lands.

## WP0 as built (2026-12-28)

The shared base follows sections 4 and 8, with these differences. Each one makes
the approved design stricter or safer; none changes an approved point.

- **No kind can be deleted yet.** The approval asks for each family's tests
  before its delete code. So `control.reclaim_relay_rows` refuses every kind, no
  relay trigger is relaxed and the reclaim role has no `DELETE` on a relay table.
  Each family package adds its own small migration: one static statement in that
  function, its grant and its trigger change. This replaces "only WP0 adds a
  migration" (section 8, decision 13).
- **The batch is saved first.** The custodian refuses every other quota
  reservation while one is open. If a source stopped after its reservation and
  then chose other relays, all storage work would stay refused. So the batch is
  saved in `recovery_relay_reclaim_batch` before the reservation and is always
  finished first. If it breaks a rule by then, its reservation is completed as a
  change that freed nothing.
- **The operation ID is random and saved**, not `uuid5(kind, keys)`. After a
  settled empty batch, the same keys must be able to use a new operation.
- **The release may pass the row cap** of ticket 44 by 16 relays. Otherwise a
  full table could never be reclaimed.
- **The reclaim role also has** `SELECT`, `INSERT` on tombstones, `DELETE` on the
  charge ledger and the saved batch, and `UPDATE` on the `singleton` column of
  `storage_usage`, which PostgreSQL needs for the storage lock.
- **An existing database needs the role first**, because the migrator can't
  create roles: `operator.provision_relay_reclaim_role`.
- **The migrator is a member of the reclaim role**, so that family migrations can
  replace its functions. The restore role check (`restore_quarantine._role`)
  accepts exactly this membership for the database owner and refuses any other.

For the family packages: a peer publisher must exist in `control.principals`
(`publication_usage` has a foreign key). Use `store.charge_relay` in place of
`store.charge` to write the ledger row.

## WP1 delivery as built (2026-12-28)

Migration `0083_delivery_reclaim` enables the kind `delivery_change`. One point
differs from the design, and one narrows it:

- **Only an admitted receipt (V1, V2) charges the sending agent.** The later
  processing of that receipt (P1, P2) charges the shared budget. If it charged
  the sender too, a sender at its 4 MiB limit could not have its receipts
  processed. Those rows would stay open, so their relays could never be
  reclaimed and the limit would never fall again. The shared cost is one relay
  per receipt until that receipt closes.
- **A row with a gap keeps every relay**, also the superseded ones, and gets no
  tombstone. So a delivery tombstone needs no `facts`.

Reader changes: `require_published` accepts an authenticated tombstone; `head`
and `latest_state` refuse it with 409, because "no head" means "capture is
inactive" to their callers; the adoption sweep and `_relay_exists` count it as
evidence. The database also refuses any relay for a tombstoned row.

For WP3: `ChildCapture.delegation_rows` (ticket 60) reads each child's latest
delegation relay. Keep that relay, or teach the query to read a tombstone.

## WP2a storage totals as built (2026-12-28)

Migration `0085_accounting_reclaim` enables the kind `accounting_change` for the
families `storage_usage` and `publication_usage` only. Goal, capacity and
allocation relays follow in WP2b, because their guards read every relay.
Differences from the design:

- **Two readers ask custody instead of using a pin (3.4).** An open goal
  evaluation and the launch of a decision job (`decisions.py`, missing from 3.4)
  name a storage relay by key. When that relay is gone, `require_change` reads
  the exact committed change from the custodian. No answer means refusal.
- **Pins that stay:** the `quotaChangeId` of an action change, and an open
  retention refund. An applied retention refund no longer needs its relays: they
  were committed with it, and only a published relay can be deleted.
- **No peer charge for accounting relays (4.5).** They stay on the shared total.
  A peer can cause them only with a message, whose own relay it does pay for, and
  they are now freed in batches.
- **Fewer than 32 superseded relays (1 MiB) wait.** Each reclaim adds one relay,
  and a request that arrives before that relay is published gets a retryable 503.
  A smaller batch would do both more often.
  That gap between a commit and its proof exists for every storage change. A
  traced run got the same 503 from an ordinary change with reclaim switched off.
- **A publisher accepts that its relay is gone.** Another publisher can store the
  terminal first, and a reclaim can then delete the relay. The slower publisher
  holds the custodian's receipt, so it no longer reports the change as pending.
  The delivery publisher (WP1) has the same correction.

## WP2b goals, capacity and limits as built (2026-12-28)

Migration `0087_goal_reclaim` enables the last three accounting families. The
rule is the one of WP2a: a published relay goes when a later published relay for
the same subject exists. Two points differ from the design:

- **A goal goes only from its oldest relay up.** The step guard pairs each
  released preparation with its later release, and the slot guard follows each
  goal to the end of its pursuit. Both stay true for what is left of a goal only
  when no relay is missing between two others. The database checks this.
- **The latest relay stays after a goal or an allocation ends (3.3).** There is
  no tombstone yet. A finished goal can still get a relay, for example when a
  held step is released, and a tombstone would refuse that. The cost is 32 KiB
  per finished goal, and it counts against the 4,096-row cap. A later package
  must first define when no further relay is possible.

## WP3a child tasks as built (2026-12-28)

Migration `0088_child_reclaim` enables the `child_change` kind. A published relay
goes when a later published relay for the same row exists. Points that differ
from the design:

- **The latest relay stays after the row ends (3.3).** There is no tombstone yet,
  for the same reason as for goals: a finished task can still get a relay, for
  example when an expiry repeats a cancellation. The cost is 32 KiB per row.
- **An attempt also keeps its latest delegation relay.** That relay holds the
  provider revision that the stop proof of ticket 60 reads. A later relay of the
  attempt doesn't repeat it.
- **Fewer than 32 such relays wait**, as for accounting.

## WP3b actions as built (2026-12-28)

Migration `0089_action_reclaim` enables the `action_change` kind: approvals,
configuration claims, disclosure decisions, disclosure sends and work attempts.
A published relay goes when a later published relay for the same subject exists.
Points that differ from the design:

- **A relay that its owning row names stays.** Claims and attempts read their
  relay by the key in the row, so the latest relay is not enough. The database
  checks the key in each owning table.
- **Broker action relays all stay.** The broker reads each one by a fixed key. A
  relay without its marker in the row must refuse the action, and an absent relay
  would look like an action from before capture.
- **The latest relay stays after the owner ends (3.3).** There is no tombstone.
- **One overflowed gap list stops this kind**, because nobody can then say which
  subject has the gap.
- Each deleted relay also frees the accounting relay that it named (32 KiB).

## WP4a sessions as built (2026-12-28)

Migration `0090_session_reclaim` enables the `session_change` kind: worker jobs,
decision jobs and checkpoints. A published relay goes when it lies between the
first relay and a later published relay of the same row. Points that differ from
the design:

- **The root and the head stay after a job ends (3.3).** There is no tombstone.
  A checkpoint has one relay, so none of its relays go.
- **Fewer than 32 such relays wait**, as for accounting.

## WP4b worker channel generations as built (2026-12-28)

Migration `0091_worker_session_reclaim` enables the `worker_session` kind. A
published channel generation of a job goes when a later published one exists, and
only from the oldest up. Points that differ from the design:

- **A generation that a checkpoint names stays**, with each later one. The
  checkpoint proof reads the relay that made its generation.
- **The guard accepts a missing start of the chain.** The oldest generation left
  must have a signed terminal and the links to its launch. The custodian compared
  the parent with its own copy before it signed.
- **Launch, checkpoint and stop relays all stay.** Each job has only one launch
  and one stop. They wait for the marker of a finished job.

Migration `0092_authority_reclaim` enables the `authority` and `fencing` kinds.
Points that differ from the design:

- **An authority relay that blocks or revokes always stays**, also when a later
  one replaced it. So a policy that is revoked often keeps each revocation.
- **An owning row with a gap or a hold keeps every relay.**
- **The fence table had no delete trigger.** Only the missing grant refused a
  delete. It now has the same guard as the other tables.

Migration `0093_membership_reclaim` enables the `membership` kind. Points that
differ from the design:

- **A suspension and a removal always stay.** Only an approval may go.
- **A late retry of a deleted approval** passes when the custodian returns its
  committed transaction. Without the custodian it is refused.

## WP6a allocations as built (2026-12-28)

Migration `0094_allocation_reclaim` enables the five allocation kinds. Points that
differ from the design:

- **One marker per allocation, not one per kind.** The tombstone holds the signed
  terminal of the issuance. The other four kinds go only when it exists.
- **"Ended" is read from the owning row**: no reservation and no continuation.
  Neither can come back. Every relay of the allocation must be published first.
- **The task relays of one allocation go together**, before its observation,
  because each one names the relay before it.

## WP6b broker actions as built (2026-12-28)

Migration `0095_action_claim_reclaim` enables the `action_claim` and
`action_observation` kinds. Points that differ from the design:

- **One marker per action.** It holds the signed terminal of the observation and
  the claim facts that a guard still compares.
- **An unknown effect does not block the reclaim.** Almost every HTTP answer
  leaves the effect unknown. The receipt never changes, and a later
  reconciliation needs only the facts in the marker.
- **An action without a published observation keeps both relays.** Its send may
  still be in progress, and absence without a marker still denies.

## WP7 consent and content as built (2026-12-28)

Migration `0096_consent_reclaim` enables the `consent` kind and migration
`0097_content_reclaim` enables the six content kinds. Points that differ from the
design:

- **Consent needs no separate enrollment marker** (decision 6). The latest relay
  of each content always stays, so "any relay exists" keeps its answer.
- **A withdrawal always stays.** Only a replaced grant may go.
- **"Content removed" is the row in `recovery_deletion_publications`.** It exists
  only after custody holds the removal.
- **A file or received relay refunds its charge less 12 KiB.** That part paid for
  the two removal proofs, the publication and the report.
- **Copies that never became content stay.** An abandoned first copy has no
  published removal.

## WP4c finished worker jobs as built (2026-12-28)

Migration `0098_finished_job_reclaim` enables the `worker_stop`, `worker_launch`
and `worker_checkpoint` kinds. Points that differ from the design:

- **One marker per job, not one per kind.** The tombstone holds the signed
  terminal of the stop, and hashes of the final job and session. The launch, each
  channel generation and each checkpoint go only when it exists.
- **The job row is closed with its marker.** The database refuses a later change,
  so the hashes in the marker stay true.
- **"Finished" is read from the owning rows**: a stopped job without a channel, a
  closed task, and no held place. A job with a gap keeps every relay.
- **A checkpoint goes only after its published removal.** Its removal and
  quarantine proofs stay, because they prove a deletion or a limit.
- **A continued job has no stop relay**, so it gets no marker here. Its session
  relays follow the rule of WP4a.

## WP4d work acceptance as built (2026-12-28)

Migration `0099_acceptance_reclaim` enables the `work_acceptance` kind. The marker
of a closed task keeps four hashes, because a read of a finished task still
compares the decision, request, terms and approval. A child of a closed parent
reads the acceptance identity from the marker.

## Closed item markers as built (2026-12-28)

Migration `0100_closed_item_markers` lets the `action_change` and `child_change`
kinds seal. Points that differ from the design:

- **The marker names the family and the subject.** Two families of one kind can
  share a subject, so the tombstone subject is a hash of both.
- **"Closed" is read from the owning row**, except for a provider decision, which
  has no owning row: its own final state closes it.
- **A denial and a revocation never seal.** Their last relay stays.
- **A late change is not refused.** Its relay stays beside the marker, because a
  marker is written once.
- Goals have their own section below.

## Decision job markers as built (2026-12-28)

Migration `0101_session_markers` lets the `session_change` kind seal a decision job
that stopped and freed its slot. Points that differ from the design:

- **The marker holds one hash of the whole recorded state**, which PostgreSQL makes
  from its own text form. A reuse of the result compares the current row with it.
- **A lost decision keeps its relays** until it is reconciled, because its slot is
  still held.
- A continued worker job keeps its root and its head.

## Goal markers as built (2026-12-28)

Migration `0102_goal_markers` lets the `accounting_change` kind seal a finished
goal. This closes the point that WP2b left open.

- **The marker comes last.** The older relays go first, from the oldest up. Only
  then the marker replaces the one relay that is left, so no guard sees half of a
  pair.
- **A goal that still holds a step keeps its last relay.** Its release can still
  come. After the release, the goal can get its marker.
- **The end is checked two times.** The last relay and the goal row must name the
  same end. After that, the database refuses another end for that row.
- The slot count reads only goals with relays, so it needs no change.
- The last limit relay of an allocation stays. It exists only when its limits were
  made stricter.

## Publisher charge as built (2026-12-28)

Work acceptance, received collection and received staging relays now also charge
the sending agent. Points that differ from section 4.5:

- **A child N3 decision never charges the peer.** Each one is a mandatory change,
  and a mandatory change must not be refused.
- **The 12 KiB of a received relay that pays for the removal proofs** stays in the
  shared budget, because a reclaim does not free it.
- A relay from an agent without a known principal, or from this agent itself, uses
  only the shared budget.

## Legend

**Verdict.** `SAFE`: custody alone proves the change once its terminal is
published, and no restore, backup or live guard reads the local relay after
publication. `DEPENDS`: restore, backup or a live guard reads the local relay
after publication. The reason names the reader.

**Reader kinds.** Each live read of a relay table is one of these kinds.

- `P` pending check: `EXISTS(... terminal_receipt IS NULL)` or a gap check.
  Reclaim deletes only published rows, so a `P` read never changes. `P` reads
  are not listed per family.
- `H` head read: the latest relay of a subject (`ORDER BY ordinal DESC LIMIT
  1`, latest sequence or generation). Its `after` state, terminal hash or
  `afterGapChangeId` extends the chain or proves the head.
- `C` chain or history read: the guard reads every relay of a subject, from
  its root, or a bounded aggregate of many subjects.
- `K` key read: the guard reads one relay by its exact change or transaction
  key (exact retry, `quotaChangeId`, a refund ID).
- `A` absence read: the guard reads "no relay" as a fact. `A-open` means
  absence is read as "legacy, skip the check" or "already published". `A-closed`
  means absence denies (`journal_capture_pending` or a 409).
- `M` marker read: the existence of any relay is a sticky "capture is on"
  marker.
- `L` lifetime cap: `SELECT count(*)` over the whole relay table refuses new
  work at a fixed row count. Reclaim lowers the count.

## 1. Facts shared by every family

| ID | Fact | Evidence |
| --- | --- | --- |
| F1 | The custodian holds the full capsule. Each family publishes by `JournalClient.commit_intent(intent, capsule)` (or `commit_file_collection` for file availability). The custodian stores the whole signed commit record. Its `data` is the typed capsule, not a digest. An exact repeat returns the same receipt; a changed capsule is a conflict. | `recovery_journal.py:8424-8442` (`commit_intent` sends the capsule), `recovery_journal.py:5443-5480` (`JournalRecord.data` includes `TransitionCapsule`), `recovery_journal_custodian.py:2497-2512` (commit handler compares the stored capsule). |
| F2 | The custodian checks parent links against its own ledger, never against the source database. | `recovery_journal_custodian.py:2968-3006` (`_terminal_by_hash`, `_delivery_parent`), `:3021` (`_session_chain`), `:2115` (`_action_change_parent`). |
| F3 | Control backups never export a relay table. `control-v81` exports `TABLES`; the only `recovery_*` table in it is `recovery_decisions`. Every relay table is listed only in `SOURCE_COLUMNS`, which the exporter uses to refuse an unknown schema. | `control_backup_v81.py:8-30`, `control_exports.py:42,51,162`. A check at `a016ab0`: `[t.name for t in TABLES if 'recovery' in t.name] == ['recovery_decisions']`. |
| F4 | Restore reads custody records and the encrypted control archive only. `restore_journal._read` pages custody with `iter_records` and checks `previousHash` on every record. `restore_records` accepts only the `control-v33` table families. No `restore_*.py` file names a `control.recovery_*` relay table. | `restore_journal.py:644-720`, `restore_journal.py:615-640` (delivery parent from custody), `restore_records.py:22,96-97,349`. Grep: no `control.recovery_` in `restore_*.py`. |
| F5 | The baseline exporter reads only the fixed `backup.*` views of the same catalogue. | `recovery_baseline.py:295-298`. |
| F6 | One backup view reads ticket 41 first-bound rows: `backup.retention_capture_metadata` over `recovery_retention_records`. The export guard `require_export_capture` reads intent, completion and terminal from it. | `migrations/versions/v0065_recovery_configuration_export.py:25-31`, `backup_retention_capture.py:20-70`, `control_exports.py:398,438,488,646`. |
| F7 | Relay rows are immutable. Each table has a trigger that refuses `DELETE` and every update except setting `terminal_receipt` once, and a `TRUNCATE` trigger. Startup refuses a runtime role with `DELETE`. | Example `migrations/versions/v0081_delivery_changes.py:71-123`; `store.py:525-541` (grant checks). |
| F8 | `charge` accepts a negative control amount. The bound is then 128 MiB and the floor is 0. `charge_publisher` has a fixed 4 MiB control bound with no safety reserve. | `store.py:82-127`, `store.py:130-170`. |
| F9 | Ticket 44 already records a numeric release as `storage_adjustment` with `controlReleased`/`payloadReleased` (retention refunds). | `recovery_accounting_change_types.py:75-95`, `recovery_retention_quota.py:83-140`. |
| F10 | Many families also have a lifetime row cap (`L`), for example `MAX_RELAYS = 4096` in `recovery_accounting_changes.py:46` (checked at `:316-321`), `MAX_OUTBOX = 1024` in `recovery_capture.py:37` (checked at `:394`). Reclaim lowers these counts. A tombstone must not count against them. | See the `L` column in section 2. |

## 2. Per-family dependence

Columns: relay table; charge (`file:line`); publication (`file:line` of the
`commit_intent` call and the terminal update); live reads after publication,
by kind; restore and backup (criterion 1); verdict. "R/B safe" means F1, F3
and F4 hold for this table: custody holds the full capsule, no backup exports
the table and no restore reader reads it.

### 2a. Change-log families (one relay per change, chained per subject)

| # | Module | Relay table | Charge | Publication | Live reads after publication | R/B | Verdict |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 1 | `recovery_accounting_changes.py` (44) | `recovery_accounting_changes` | 32 KiB `:406` | `:489`, `:494` | `H` `require` latest per subject `:183-204`; `H` `latest_allocation_limits` `recovery_allocation_limits.py:34-55`; `C` aggregates `goals.py:50-63,404-460`, `planning.py:65-80,1864-1900`; `K` `require_change` `:516-522` from `recovery_action_changes.py:376-379` (`required=True`), `require_storage_quota` `recovery_quota_accounting.py:64-70`; `K`+`A-closed` evaluation owners `reassessment.py:337-346`; `K`+`A` retention refund IDs `retention.py:419-430`; `K`+`A` `require_authority_quota_owner` `recovery_authority.py:97-110`; `L` `:316-321` | safe | DEPENDS: head, aggregates and exact-key readers. |
| 2 | `recovery_action_changes.py` (45 lifecycle) | `recovery_action_changes` | 16 KiB `:299` | `:477`, `:482` | `H`+`K` `require` latest or exact change `:381-430`, then `K` its `quotaChangeId` `:376-379`; `A-open` when no row and no `change_id` `:418-421` | safe | DEPENDS: head and its quota pin. |
| 3 | `recovery_child_changes.py` (46) | `recovery_child_changes` | 32 KiB `:523` | `:619`, `:624` | `H` `require`, `latest_state` `:228-275`; `C` `require_child_history` `:276-325`; `H` latest `delegation` relay `cancellation.py:367-373`, `delegation_tracker.py:554-560` | safe | DEPENDS: head, latest delegation head, history. |
| 4 | `recovery_session_changes.py` (47) | `recovery_session_changes` | 32 KiB `:632` | `:748`, `:753` | `H` `latest_state` `:288-301`; `C` `relays`, `chain` (root is the first relay) `:303-365`; `C` `require_history` `:367-418`; `C` `continued_chain` `recovery_continued_jobs.py:250-268`; checkpoint removal join `recovery_worker_checkpoint.py:597-606` | safe | DEPENDS: job root and head. |
| 5 | `recovery_delivery_changes.py` (48) | `recovery_delivery_changes` | 32 KiB `:784` | `:935`, `:940` | `H` `require_published`/`head`/`latest_state` incl. `afterGapChangeId` `:461-516`; `A-open` adoption treats a row without relay as legacy and adopts it again `:1099-1120`, `:1175-1187`; `A` `receipt_evidence` `delivery.py:712-727`; `K` `_relay_written` `reassessment.py:63-70` | safe | DEPENDS: head, gap link, adoption. |

### 2b. Entity families (one relay per owning entity, often the capture state)

| # | Module | Relay table | Charge | Publication | Live reads after publication | R/B | Verdict |
| --- | --- | --- | --- | --- | --- | --- | --- |
| 6 | `recovery_accounting.py` (allocation) | `recovery_accounting_outbox` | 16 KiB + `ALLOCATION_BYTES` `:617` | `:401`, `:413` | `A-open` "no proof for legacy allocations" `:121-122`; `C` `require_goal_issuance_publication` `:126-145`; join with `terminal_receipt IS NOT NULL` selects elapsed closures `recovery_allocation_closure.py:249-262`; `L` `:611` | safe | DEPENDS: absence skips the proof; reclaim would stop elapsed closure. |
| 7 | `recovery_action.py` | `recovery_action_claims`, `recovery_action_observations` | 16 KiB `:478`; 16 KiB safety `:797` | `:613`/`:623`; `:892`/`:902` | `K`+`A-closed` `_published_claim` `:126-160` then `action_capture_unavailable` `:265-268`; `_published_observation` `:181-215`; `L` `:374,470,789` | safe | DEPENDS: absence denies execution. |
| 8 | `recovery_allocation_claim.py` | `recovery_allocation_claims` | 16 KiB `:351` | `:184`, `:206` | `A-open` `require_allocation_claim_publication` passes with no row `:62-72`; `A-closed` claim flow `:395-397`; `L` `:342` | safe | DEPENDS: absence reads as "never claimed". |
| 9 | `recovery_allocation_task.py` | `recovery_allocation_tasks` | 16 KiB safety `:390` | `:234`, `:246` | `C` `_history` per goal or allocation, ordered by `before_revision`, joined to observations `:76-90`; `L` `:381` | safe | DEPENDS: revision chain. |
| 10 | `recovery_authority.py` (42) | `recovery_authority_outbox` | 16 KiB `:266` | `:377`, `:386` | `H` `require_current` latest by `sequence` `:336-357`; `A-open` when owner sequence is 0 `:349-352`; `K` `find` `:316`; `L` `:255` | safe | DEPENDS: head by sequence. |
| 11 | `recovery_collection.py` | `recovery_collection_outbox` | 16 KiB + `ORIGIN_BYTES` `:501-505` | `:292`, `:299` (also `recovery_collection_history.py:49`) | `A-open` legacy content `:113-115`; `K` exact retry `:376,483`; parent plan for derived ancestry `recovery_derived_collection.py:161`; `L` `:493` | safe | DEPENDS: absence skips the check; descendants read the plan. |
| 12 | `recovery_consent.py` | `recovery_consent_outbox` | 12 KiB safety `:188` | `:361`, `:371` | `M` `required()` uses "any consent relay exists" as the sticky capture marker `:149-162`; `K` `_relay` `:58`; `L` `:183` | safe | DEPENDS: deleting every relay turns capture off (fail open). |
| 13 | `recovery_derived_collection.py` | `recovery_derived_collection_outbox` | 96 KiB + `ORIGIN_BYTES` `:594-597` | `:321`, `:330` | `A-open` legacy `:81-83`; ancestry `:161-195`, `:424-433`; `K` retry `:407,568`; `L` `:585` | safe | DEPENDS: ancestry and absence. |
| 14 | `recovery_file_collection.py` | `recovery_file_collection_outbox` | 32 KiB `:452` | `:515`, `:522` | `A-open` falls back to the staging check `:92-95`; mutable completion `:495`; retention deadline `retention.py:38-46`; cleanup `retention_files.py:89-97`; ancestry `recovery_derived_collection.py:192-195`; `L` `:447` | safe | DEPENDS: retention deadline and ancestry. |
| 15 | `recovery_file_staging.py` | `recovery_file_staging` | 24 KiB `:405` | `:545`, `:554` | Row is mutable staging state (`end_outcome` `:202`, `completion` `:285`); `staging_pending` `:500-513`; `K` `:65,368`; `L` `:375` | safe | DEPENDS: row is live state until staging ends. |
| 16 | `recovery_membership.py` | `recovery_membership_changes` | 16 KiB safety `:531` | `:586`, `:611` | `C` `_published_history` per member `:249-271`; `A-open` `require_membership_event_publication` returns with no row `:309-328`; `K` `_load` `:190`; `L` `:425,526` | safe | DEPENDS: history and absence. |
| 17 | `recovery_received_collection.py` | `recovery_received_collections` | 64 KiB (+4 KiB first enrollment) `:307` | `:517`, `:526` | Mutable admission and completion `:358,429,472`; `received_pending` `:155-165`; retention deadline `retention.py:45`; cleanup `retention_files.py:93`; ancestry `recovery_derived_collection.py:178-181,429`; `L` `:248` | safe | DEPENDS: live state, retention and ancestry. |
| 18 | `recovery_task_derivation.py` | `recovery_task_derivation_outbox` | 96 KiB + `ORIGIN_BYTES` `:490` | `:440`, `:449` | `A-open` legacy `:139-141`; ancestry `recovery_derived_collection.py:167,428`; `K` retry `:583,649`; `L` `:484` | safe | DEPENDS: ancestry and absence. |
| 19 | `recovery_work.py` | `recovery_work_acceptances` | 24 KiB `:295` | `:508`, `:515` | `A-closed` `work_acceptance_capture_required` `:487-489`; `A-closed` parent acceptance for a child binding `requester.py:520-529`; `L` `:291` | safe | DEPENDS: absence denies the task forever. |
| 20 | `recovery_worker_checkpoint.py` | `recovery_worker_checkpoints`, `recovery_worker_checkpoint_removals` | 24 KiB `:423`; 4 KiB `:880` | `:555`/`:562`; `:861` | `K` `_relay` `:207-216`; removal candidates join `:597-606`; `A` removal published marker `:870-875`; `L` `:418` | safe | DEPENDS: removal progress and key reads. |
| 21 | `recovery_worker_launch.py` | `recovery_worker_launches` | 32 or 96 KiB `:212,236` | `:570`, `:577` | `A` `job_root` and "first job" test `:485-500`, `recovery_continued_jobs.py:256-262,663`; launch capsule is the root of `verify_session_history`; join `recovery_worker_stop.py:806-810`; `L` `:198` | safe | DEPENDS: job root. |
| 22 | `recovery_worker_session.py` | `recovery_worker_sessions` | 24 KiB `:294` | `:340`, `:347` | `C` `verify_session_history` walks every generation from the launch `:132-170`; `K` parent generation `recovery_worker_checkpoint.py:326-340`; `L` `:280` | safe | DEPENDS: full generation chain. |
| 23 | `recovery_worker_stop.py` | `recovery_worker_stops` | 24 KiB safety `:481` | `:838`, `:845` | `A` existence triggers the stop proof check `recovery_worker_launch.py:383-392`; `C` `require_capacity_publication` `:800-815`; `K` `_relay` `:504-520`; `L` `:425` | safe | DEPENDS: absence skips the stop proof (fail open). |

### 2c. Extra families found by grep (not in the Scope table)

The grep was `charge(` and `*_BYTES` in `src/mycelial/services/`, then every
`INSERT INTO control.recovery_*`. These charge relay or relay-like bytes and
no path refunds them. The issue says a family found later is in scope.

| # | Module | Relay table | Charge | Publication | Live reads after publication | R/B | Verdict |
| --- | --- | --- | --- | --- | --- | --- | --- |
| X1 | `recovery_allocation_closure.py` | `recovery_allocation_closures` | 16 KiB safety `:364` | `:177`, `:190` | `C` `require_goal_closure_publication` `:55-70`; `A` closed-allocation selection `:227`; `L` `:356` | safe | DEPENDS. |
| X2 | `recovery_allocation_observation.py` | `recovery_allocation_observations` | 16 KiB safety `:405` | `:320`, `:335` | `C` `require_goal_observation_publication` `:98`; `K` `:124`; join `recovery_allocation_task.py:81`; `L` `:396` | safe | DEPENDS. |
| X3 | `recovery_capture.py` (43 fencing) | `recovery_journal_outbox` | 8 KiB `:400` | `:231`, `:238` | `C` `require_capture_barrier` verifies every row and needs the current generation's row `:115-142`; `L` `MAX_OUTBOX = 1024` `:37,394` | safe | DEPENDS: current generation head. Older generations are not needed. |
| X4 | `recovery_revocation.py` | `recovery_revocation_outbox` | 32 KiB safety `:304` | `:178`, `:197` | `K` exact-retry identity by target digest `:131,257,293`; `L` `:298` | safe | DEPENDS: retry identity. Operator-only, low volume. |
| X5 | `recovery_retention_floor.py` | `recovery_retention_floor_operations` | 16 KiB safety `:309` | `:420`, `:425` | `K` exact-retry identity `_load` `:189,271,362`; `L` `:304` | safe | DEPENDS: retry identity. |
| X6 | `recovery_deletion.py` | `recovery_deletion_publications` | 4 KiB `:357` | `:219`, row insert `:360` | `A` "no row" means "removal not published" `pending` `:255-272`, `publish_removals` `:298,344` | safe | DEPENDS: absence restarts publication. |
| X7 | `recovery_first_bound.py` (41) | `recovery_retention_records` | 32 KiB `:468` and publisher 32 KiB `:470` | `:631`, `:638`; removal `recovery_record_removal.py:333-339` | Backup export guard (F6); first-bound guards `recovery_records.py:129,210`, `work.py:2435`, `coordinator.py:686`, `delivery.py:800` | **backup reads it** | DEPENDS (backup). Not a change relay: it is the per-record retention state for the life of the record. Excluded from reclaim (decision 14). |

Other `charge(` calls (for example `recovery_capture.py:270`,
`recovery_deletion.py:247`, enrollment rows) charge enrollment rows once per
producer. They are bounded and not relays.

### 2d. Restore and backup verdict (criterion 1)

For every family in 2a, 2b and 2c except X7: restore and the control backups
never treat the local relay as the only proof of a change once custody holds
its terminal (F1, F3, F4, F5). For X7 the backup export guard reads the local
row (F6). X7 is not in the Scope table and is not reclaimed.

## 3. Live-guard analysis and retained forms

### 3.1 General rules

- G1. Reclaim deletes only rows with a terminal. So every `P` read keeps its
  meaning.
- G2. A guard must never read "row deleted" as "legacy" or "unpublished".
  Every `A` and `M` read must first look for the retained form of section 3.2.
- G3. A guard that extends a chain (`H`) must find the published head. The
  head is never deleted while its subject is open.
- G4. A guard that walks a chain from its root (`C`) must start from a
  retained, signed baseline (the root or the last reclaimed terminal), never
  from an unauthenticated gap (criterion 5).
- G5. A relay read by exact key (`K`) from another family or from a live row
  is pinned until that reader can no longer ask (section 3.4).
- G6. Lifetime caps (`L`) count only live relay rows, not retained forms.

### 3.2 Retained forms

| Form | Content | Charge | Used for |
| --- | --- | --- | --- |
| Head relay | The latest relay row of an open subject, unchanged. | The family's existing relay charge (unchanged). | `H` reads and chain extension. Nothing new to authenticate. |
| Root relay | The first relay of a chain whose guard starts at the root (session K1/D1 root, worker launch). Kept while the job is open. | Existing charge. | `C` reads from the root. |
| Tombstone | New table `control.recovery_relay_tombstones`: `relay_kind` (closed enum), `subject` (uuid), `row_key` (uuid), `head_change_key` (uuid), `head_ordinal` (bigint), `terminal_receipt` (the signed custodian `AppendReceipt` of the last change, at most 1,024 bytes by `CHECK`), `facts` (closed per-kind JSON, at most 512 bytes, or null), `sealed_xid`. No body, no free text, no credentials. | 2 KiB fixed (`TOMBSTONE_BYTES`). A row that does not fit is refused; the subject stays as a head relay. | `A`, `M` and closed-subject `H` reads. The terminal receipt keeps the "verify the signature before trust" rule. |

A subject is **open** while its owning SQL row can still change through the
family. It is **closed** when a per-family closed predicate holds under the
owning row lock (section 3.3). Only a closed subject gets a tombstone. A
tombstone ends the chain: a new change on a closed subject is refused with
`journal_conflict`.

The custodian side keeps every record (F1, F2). Its growth belongs to ticket
49 (triage decision 2).

### 3.3 Per-family retained form and closed predicate

These are the proposed forms. Each work package confirms its predicate with a
test before deletion code for that family lands.

| # | Family | Delete without a retained form | Retain while open | Closed predicate (tombstone) | Tombstone `facts` |
| --- | --- | --- | --- | --- | --- |
| 1 | accounting | Every published relay below the subject head, except pinned keys (3.4). | Head per subject. `storage_usage` and `publication_usage` subjects never close. | Goal subjects: goal lifecycle terminal (`achieved`, `failed`, `cancelled`, `expired`) and no pending relay or gap. Allocation-limit subjects: allocation closed. The goal and step aggregates then exclude tombstoned goals. | lifecycle code, goal revision |
| 2 | action changes | Published relays below the head. | Head per subject, with its quota pin. | Owning approval, disclosure or send row final. | `afterSha256` |
| 3 | child | Published relays below the head, except the latest `delegation` relay of the subject. | Head and latest delegation relay. | Attempt or task settled (`task_settled`/`stopped` decision recorded). | delegation `providerRevision`, `providerSha256` |
| 4 | session | Published relays between root and head. | Root and head per job. | Job finished, returned or stop reconciled, checkpoint removed. | root origin, root record hash, head generation |
| 5 | delivery | Published relays below the head (V1 under P1/P2/P3; D2 under D3). | Head per row. | Inbox `processed` with its slot released; outbox `recorded`. | `afterGapChangeId` of the head, if any |
| 6–9, X1, X2 | allocation group | None while the allocation is open. | The entity relay. | Allocation closed and its claim, observation, task and closure relays published. One tombstone per allocation and kind. | state code, revision |
| 7 | action claims | None while the action is open. | Claim and observation relays. | Observation published and action final. | claim and observation terminal hashes |
| 10 | authority | Published relays with `sequence` below the owner's `recovery_sequence`. | Latest by sequence. | Never closes (live authority). | — |
| 11, 13, 14, 17, 18 | collection group | None while the content exists: descendants and retention read the plan. | The entity relay. | Content removed and its removal published (ticket 41 D16). Then delete with no tombstone, because no reader remains. | — |
| 12 | consent | None. | All relays, until the marker (`M`) is replaced by a tombstone or a sticky enrollment row. | Content removed. | — |
| 15 | file staging | None while staging is live. | The row. | `end_outcome` set, completion published. | outcome code |
| 16 | membership | Published relays below the member's latest revision. | Latest per member. | Member removed. | revision |
| 19 | work | None while the task can be a parent. | The relay. | Task terminal and no child can bind to it. | acceptance transaction ID |
| 20 | checkpoint | Removal relays after their removal is final. | Checkpoint relay until removed. | Checkpoint removal published. | — |
| 21, 22 | launch, session generations | Published session generations between the launch and the head generation. | Launch relay (root) and head generation. | Job stopped and its stop relay published. | initial job and session hashes, head generation |
| 23 | stop | None while the job row exists. | The relay. | Job stopped, capacity released and published. | stop kind |
| X3 | fencing | Every published generation below the current one. | Current generation. | Never closes. | — |
| X4, X5 | revocation, retention floor | None (retry identity). Low volume, operator or safety paths. | All. | Not reclaimed in ticket 62 (open question Q6). | — |
| X6 | deletion publications | None: absence means "not published". | All. | The `retention_removals` row is gone. | — |
| X7 | first bound | Not reclaimed. | — | — | — |

### 3.4 Pins

An accounting relay is pinned, and never deleted, while one of these readers
can still ask for it by key:

- a retained head of another family names it as `quotaChangeId`
  (`recovery_action_changes.py:376-379`);
- a retention refund row names it as `quota_refund_id` or
  `quota_publisher_change_id` and the refund is not applied
  (`retention.py:419-430`);
- a goal evaluation that is not `done` names its creation or event operation
  (`reassessment.py:337-346`);
- a storage gap exists and the authority owner names it
  (`recovery_authority.py:97-110`).

The pin predicate runs inside the reclaim function. Each pin is one indexed
probe; no scan.

### 3.5 Bytes after reclaim

Per closed subject the lasting cost is one 2 KiB tombstone instead of all its
relays. Examples (accounting enrolled):

- One processed event: today V1 32 KiB + P2 32 KiB + two accounting relays
  64 KiB = 128 KiB. After reclaim: one 2 KiB tombstone. The storage
  accounting head is shared by the whole agent.
- One recorded outbox send: D1 + D2 + D3 = 96 KiB plus accounting. After
  reclaim: 2 KiB.

At 2 KiB, `CONTROL_LIMIT` (124 MiB) holds about 63,000 closed subjects. Each
closed delivery subject also has a permanent inbox or outbox row (spent
identity, ticket 48 X2). So relay growth becomes proportional to an existing
permanent growth. It is still not bounded in time. See Q2.

## 4. Reclaim design

### 4.1 Who runs it

- The server loop runs `RelayReclaimer.reclaim_due()` next to the existing
  `publish_due` hooks. It runs as the runtime role.
- Deletion goes only through one function,
  `control.reclaim_relays(kind control.relay_kind, keys uuid[], terminal_hashes text[], refund_operation uuid)`.
  It is `SECURITY DEFINER`, `SET search_path=pg_catalog,control`, and owned
  by a new `NOLOGIN` role `<database>_relay_reclaim`. That role has `DELETE`
  on the relay tables and nothing else. The runtime role gets `EXECUTE` only.
- The function has one static statement per relay kind in a closed `CASE`.
  It uses no dynamic SQL and takes no table name.
- Each relay trigger keeps its `DELETE` refusal except when `current_user` is
  the reclaim role recorded in a new singleton table
  `control.recovery_relay_reclaim_role`. `TRUNCATE` stays refused. `UPDATE`
  rules do not change. Startup still refuses a runtime role with `DELETE`,
  `TRUNCATE` or extra `UPDATE` (`store.py:525-541`), and also refuses
  `EXECUTE` on the function for any role other than the runtime role.
- Tombstones: `INSERT` only through the same function; `UPDATE`, `DELETE`
  and `TRUNCATE` refused by trigger.

### 4.2 Conditions (checked in SQL, under the storage lock)

For every key in the batch the function checks, and refuses the whole batch
if one fails:

1. The relay exists, has a `terminal_receipt`, and the receipt's
   `recordHash` equals the hash the caller verified.
2. No gap row names its subject (`recovery_*_gaps`, `*_health.capture_gap`).
3. No relay of the same subject with a lower ordinal is unpublished.
4. It is not the subject head, unless the call seals the subject and the
   closed predicate holds under the owning row lock.
5. It is not a root relay that a `C` guard of an open subject reads.
6. It is not pinned (3.4).
7. The tombstone, if any, fits its bounds.

"No pending intent names the row" (triage decision 2): a pending intent for
the next change of an open subject names the head as parent. The head is never
deleted while the subject is open, and a closed subject accepts no new change.
So a pending intent never loses its parent.

Before the call, Python reads each candidate with the family's own validator
(signatures on intent and terminal, `verify_append_receipt`). Then it calls
`read_transaction(transactionId)` on the custodian for each candidate and
requires `state="committed"` and the same terminal receipt. This proves that
the custodian holds the terminal now, not only that it once signed it.

### 4.3 Refund and accounting

- In one transaction: take the storage lock, check the conditions, delete,
  insert tombstones, then `charge(connection, -released, 0, admission=False)`.
  `released` is the sum of each deleted relay's recorded relay charge, minus
  each new tombstone's 2 KiB. The function computes it; the caller cannot
  pass an amount.
- The recorded charge comes from a new ledger row per relay,
  `control.recovery_relay_charges(relay_kind, relay_key, control_bytes, publisher_id)`,
  written by the owning transaction with the relay (WP0 helper). For relays
  committed before the ledger exists, the function uses the family's fixed
  relay constant for that row's kind (for example 32 or 96 KiB for a launch,
  chosen by the capsule kind). It never refunds `ORIGIN_BYTES`,
  `ALLOCATION_BYTES`, enrollment bytes, payload bytes or queue slots.
- Ticket 44: the transaction records one `storage_adjustment` change with
  `controlReleased=released` (owner `refund_operation`), and one
  `publisher_adjustment` per publisher in the batch (4.5), as
  `recovery_retention_quota._capture_refund` does. The intents are reserved
  before SQL with the existing short custody deadline.
- The refund is applied first. The transaction's own accounting relay charges
  then use `safety=True`, so the reclaim can run when storage is above
  `CONTROL_LIMIT`. A batch runs only if `released` is larger than the
  accounting relay bytes it adds.
- It never refunds a queue slot, a spent identity, a quota owner or a
  publisher payload.

### 4.4 Bounds

- At most 64 relays per batch, one relay kind per batch, at most 8 distinct
  publishers per batch, at most 16 batches per poll.
- Candidates are selected by index in ordinal order with a per-kind cursor,
  as in ticket 48 decision 41.
- A batch that fails a condition is not shrunk or truncated. It is refused
  and the cursor moves past the failing key after the next scan.

### 4.5 Publisher charge (triage decision 1)

- A relay whose owning row was admitted by an authenticated peer is also
  charged to that peer with `charge_publisher(..., RELAY_BYTES)` in the same
  transaction, and the ledger row names the peer. Reclaim refunds the peer.
  A tombstone is never charged to a publisher.
- Families with a peer publisher (the owning row stores the peer principal):
  - delivery inbox changes V1, V2, V3, P1, P2, P3 (`inbox.principal_id`);
  - ticket 44 accounting relays committed in those transactions;
  - child N3 decisions written while a peer `work.request` is received;
  - work acceptance (`recovery_work_acceptances.requester_id`);
  - received collection and received staging (the sending agent).
- No peer publisher (shared budget only): owner commands, outbox D1–D3,
  coordinator and fencing, worker launch, session and stop, allocation
  families, action claims, collections from owner uploads, consent,
  membership, authority, revocation, retention floor, deletion publications.
- Mandatory (safety) relays are not charged to the publisher. `charge_publisher`
  has no reserve (F8), and a stop must never be refused (ticket 48
  decision 5). Their ledger row has `publisher_id = NULL`.
- Each publisher charge adds one ticket 44 `publisher_adjustment` relay to
  the transaction. That relay is reclaimable like the others.

### 4.6 Custody outage, interruption and retry

- **Custody outage.** `read_transaction` or the ticket 44 intent fails.
  Nothing is deleted or refunded. Ordinary work that needs custody is refused
  anyway. Mandatory work still uses the 4 MiB reserve.
- **Storage gap.** If `storage_usage` has an accounting gap, `require` denies
  (`recovery_accounting_changes.py:169-204`), so the refund cannot be
  recorded. Reclaim pauses with ordinary admission until ticket 49 closes the
  gap. This is existing behaviour.
- **Interrupted reclaim.** Delete, tombstones, refund and the ticket 44
  relays commit in one SQL transaction. A crash before commit changes
  nothing. A crash after commit leaves pending ticket 44 relays. The existing
  `publish_due` publishes them, and the pending storage relay blocks the next
  ordinary charge until then.
- **Exact retry.** `refund_operation = uuid5(kind, sorted keys)`. A retry of
  the same batch before commit re-reserves the identical plan (ticket 44
  original proposal). After commit the rows are gone, so a later batch has
  other keys. A refund is computed only from rows deleted in the same
  transaction, so a double refund is impossible.
- **Exact retry of a reclaimed change.** A caller that asks for a reclaimed
  key with `required=True` gets the subject's head or tombstone check first.
  If neither proves it, it asks the custodian with `read_transaction`. Without
  custody it denies with `journal_capture_pending`.

### 4.7 Chain authentication (criterion 5)

- The custodian keeps every record and checks parents in its own ledger (F2).
  Restore reads the full custody chain and checks `previousHash` on every
  record (F4). Local reclaim removes no custody record, so restore never sees
  a gap. Custody-side compaction stays as the 31 design says: only an
  independently anchored safe snapshot may replace a complete prefix
  ([31 design](31-design.md), line 317). That is ticket 49's work.
- Locally, a reclaimed prefix is replaced by signed evidence: the retained
  root relay, the head relay, or the tombstone's custodian-signed terminal
  receipt. A `C` guard starts from that signed baseline and checks every
  remaining link. It never accepts "no rows before the head" without one.
- A forged tombstone cannot pass: only the reclaim role can insert it, and
  each guard verifies its terminal receipt signature with the producer profile
  before trust.

## 5. Decisions

Each is marked Recommended with its reason.

1. Recommended: verdict per family as in section 2. Restore and backup are
   safe for every relay table (F1–F5). Every family is DEPENDS because of
   live guards. Reason: the rule of this ticket counts live guards.
2. Recommended: delete published relays only through one SECURITY DEFINER
   function owned by a dedicated `NOLOGIN` reclaim role, with static SQL per
   kind. The runtime role keeps no `DELETE`. Reason: least privilege, and the
   cleanup functions of ticket 41 (`cleanup_expired_payloads`) set the
   precedent.
3. Recommended: keep the head relay of every open subject and the root
   relay where a guard starts at the root. Reason: guards then need no new
   authentication logic while a subject is open.
4. Recommended: a closed subject keeps a 2 KiB tombstone with the signed
   terminal receipt, and accepts no new change. Reason: guards keep the
   "verify before trust" rule, and absence is never read as legacy.
5. Recommended: collection-group relays (11, 13, 14, 17, 18) are deleted
   only after the content is removed and the removal is published, with no
   tombstone. Reason: descendants and retention read their plans for the life
   of the content.
6. Recommended: consent (12) needs a sticky enrollment marker before any of
   its relays is deleted. Reason: `required()` reads "any relay exists" as
   capture-on (`recovery_consent.py:149-162`).
7. Recommended: pin accounting relays named by a live reader (3.4) instead
   of keeping a per-relay index of reclaimed keys. Reason: no new per-relay
   growth.
8. Recommended: before deleting, confirm each candidate with the custodian
   (`read_transaction`) as well as the local signature. Reason: proof that
   custody holds the terminal now; one bounded local RPC per relay.
9. Recommended: refund only the ledger's recorded relay bytes, or the
   family's fixed relay constant for older rows. Reason: never refund origin,
   allocation, enrollment, payload or queue charges.
10. Recommended: apply the refund first and charge the reclaim's own ticket
    44 relays with `safety=True`. Reason: reclaim must run when storage is
    full, and its net effect is always a release.
11. Recommended: publisher charge only for relays whose owning row a peer
    admitted, refunded at reclaim; mandatory relays never charge a publisher.
    Reason: fair share without refusing stops.
12. Recommended: tombstones and retained heads do not count against lifetime
    row caps (`L`). Reason: the caps bound pending history, not closed
    subjects.
13. Recommended: one migration `v0082_relay_reclaim` with backup
    `control_backup_v82.py` (`control-v82`) adds the tombstone, ledger and
    reclaim-role tables, the function and the trigger changes for every relay
    table. The new tables are classified as source columns and never exported.
    Reason: one migration avoids parallel schema edits.
14. Recommended: exclude X7 (`recovery_retention_records`) from reclaim.
    Reason: the backup export guard reads it, and it is per-record retention
    state, not a change relay.
15. Recommended: reclaim never changes a capture scope, `coverageScopes`
    stays empty and restored work stays quarantined. Reason: ticket 49 and 50
    own coverage.

## 6. Stop and ask the user

Criterion 1 says: if a family's restore or backup depends on its local relay,
stop and ask. No family in the Scope table depends on its relay for restore or
backup. Only X7, which is outside the Scope table, does (decision 14).

Under the stricter rule of this phase (live guards count), every family is
DEPENDS. The user must confirm before deletion code for each group:

- S1. Change-log families 1–5 and X3: approve "head kept, tombstone at
  close" (decisions 3, 4).
- S2. Entity families 6–10, 15, 16, 19–23, X1, X2: approve per-entity
  tombstones at close, with the closed predicates of 3.3.
- S3. Collection group 11, 13, 14, 17, 18: approve "delete after content
  removal" (decision 5). Until then these relays stay.
- S4. Consent 12: approve the sticky marker (decision 6).
- S5. X4, X5, X6: approve "not reclaimed in ticket 62" (Q6).
- S6. X7: approve the exclusion (decision 14).

## 7. Open questions for the user

- **Q1 (triage decision 1 open item).** Do relays with no peer publisher
  (owner and local transitions) charge only the shared budget?
  Recommended: yes. The owner can only exhaust its own agent, and local
  transitions follow work that a peer or the owner already paid for.
- **Q2.** A closed subject keeps a 2 KiB tombstone for ever, next to its
  permanent spent-identity row. A peer within its limits can still grow
  shared storage by about 2–3 KiB per event, for ever (about 40,000–60,000
  events). Is this acceptable for tickets 37–39, with the final bound left to
  ticket 49 compaction? Recommended: yes for 62, and record it in ticket 49
  and in `services.md`. A two-hour soak at the Q7 rate uses about 3 MiB.
- **Q3.** The publisher's 4 MiB control quota is shared with network
  publications and ticket 41 first-bound records. 4 MiB holds about 128
  in-flight 32 KiB relays. Recommended: keep 4 MiB; reclaim runs every poll,
  so in-flight relays stay well below it. Measure in ticket 38.
- **Q4.** Each peer transaction then writes one more ticket 44
  `publisher_adjustment` relay (32 KiB, reclaimable). Recommended: accept it;
  folding the publisher change into the storage change would change ticket
  44's frozen capsule.
- **Q5.** Reclaim role: a dedicated `NOLOGIN` function owner (recommended),
  or a separate login role and pool for the reclaimer? Recommended: the
  function owner, because a second login credential adds a secret to manage.
- **Q6.** Revocation (X4), retention floor (X5) and deletion publications
  (X6) use the relay as an exact-retry identity or as "published" marker.
  They are low volume (operator or cleanup paths). Recommended: leave them
  out of ticket 62 and record them in ticket 49.
- **Q7.** Collection-group relays (up to 96 KiB each) stay until the content
  is removed (decision 5). Content lives for its retention period.
  Recommended: accept, because content bytes already dominate and retention
  bounds them; a smaller retained plan form needs a capsule change in the
  frozen ticket 31 design.

## 8. Work packages

WP0 lands first. WP1–WP8 then run in parallel. Only WP0 adds a migration,
the function, the tables or shared helpers. Each later package owns the
adapter for its families: candidate selection, closed predicate, tombstone
facts, guard changes (G2–G5) and the publisher charge in its owning
transactions.

| WP | Families | Files (exclusive) | Depends on |
| --- | --- | --- | --- |
| WP0 shared mechanism | — | new `migrations/versions/v0082_relay_reclaim.py`; new `control_backup_v82.py`; `control_exports.py` (`TABLE_SET_VERSION`, import); `restore_records.py` (`SUPPORTED_CATALOGS` entry); new `recovery_relay_reclaim.py` (`RelayReclaimer`, adapter protocol, batch, custody check, refund with ticket 44, tombstone read helper `retained_head`); `store.py` (wiring, `charge_relay` helper that charges shared and publisher and writes the ledger row, grant checks); `operator.py` (reclaim role and `EXECUTE` grant); `server.py` (loop hook); `recovery_quota_accounting.py` (release path for reclaim); new `tests/test_relay_reclaim.py`; new `tests/integration/test_recovery_relay_reclaim_postgres.py` | — |
| WP1 delivery | 5 | `recovery_delivery_changes.py`, `delivery.py`, `reassessment.py`, `coordinator.py`, new `tests/test_relay_reclaim_delivery.py` | WP0 |
| WP2 accounting | 1 | `recovery_accounting_changes.py`, `goals.py`, `planning.py`, `recovery_allocation_limits.py`, `retention.py` (pin predicate only), `goal_outcomes.py`, `renewal.py`, new `tests/test_relay_reclaim_accounting.py` | WP0 |
| WP3 child and action changes | 2, 3 | `recovery_child_changes.py`, `recovery_action_changes.py`, `cancellation.py`, `delegation_tracker.py`, new `tests/test_relay_reclaim_child_action.py` | WP0 |
| WP4 session and workers | 4, 19–23 | `recovery_session_changes.py`, `recovery_continued_jobs.py`, `decisions.py`, `recovery_work.py`, `requester.py`, `recovery_worker_launch.py`, `recovery_worker_session.py`, `recovery_worker_stop.py`, `recovery_worker_checkpoint.py`, `work.py` (publisher charge in `_receipt` and acceptance only), new `tests/test_relay_reclaim_session_worker.py` | WP0 |
| WP5 authority, membership, fencing | 10, 16, X3 | `recovery_authority.py`, `authority.py`, `recovery_membership.py`, `recovery_capture.py`, new `tests/test_relay_reclaim_authority.py` | WP0 |
| WP6 allocation and action claims | 6–9, X1, X2 | `recovery_accounting.py`, `recovery_allocation_claim.py`, `recovery_allocation_closure.py`, `recovery_allocation_observation.py`, `recovery_allocation_task.py`, `recovery_action.py`, new `tests/test_relay_reclaim_allocation.py` | WP0 |
| WP7 collections and consent | 11–15, 17, 18 | `recovery_collection.py`, `recovery_collection_history.py`, `recovery_derived_collection.py`, `recovery_task_derivation.py`, `recovery_file_collection.py`, `recovery_file_staging.py`, `recovery_received_collection.py`, `recovery_consent.py`, `retention_files.py`, new `tests/test_relay_reclaim_collection.py` | WP0; `retention.py` is WP2's: WP7 asks WP2 for the deadline join change, or the coordinator merges it. |
| WP8 docs and installed cases | all | `docs/toolchain/services.md` (bound and reclaim), `docs/recovery.md`, `GLOSSARY.md` (tombstone, reclaim), installed cases per family in the WP0 integration file through a new driver `tools/recovery_relay_reclaim_fixture.py` | WP1–WP7 |

X4, X5, X6 and X7 have no package (S5, S6).

## 9. Tests

Each security test must fail before its code exists (red first).

### Unit (per family package, plus WP0 for the mechanism)

- U1 normal reclaim: published superseded relays are deleted; the head stays;
  storage and publisher totals drop by exactly the recorded bytes; one
  `storage_adjustment` change with `controlReleased` is recorded.
- U2 seal: a closed subject gets one tombstone; its guards still pass; a new
  change on it is refused with `journal_conflict`.
- U3 custody outage: `read_transaction` or the ticket 44 intent fails;
  nothing is deleted or refunded.
- U4 interrupted reclaim: a fault after delete and before commit leaves all
  rows and totals; a fault after commit leaves pending ticket 44 relays that
  `publish_due` publishes, and the next ordinary charge waits for them.
- U5 exact retry: the same batch after an interruption reserves the same
  ticket 44 plan; a second run after commit refunds nothing.
- U6 forged or premature reclaim, each refused with no change: relay without
  terminal; wrong terminal hash; subject with a gap; earlier unpublished
  relay; open subject head; root of an open chain; pinned accounting relay;
  closed predicate false; caller-chosen amount; runtime role direct `DELETE`
  and `TRUNCATE`; `EXECUTE` by another role; tombstone insert by the runtime
  role; tombstone over its bounds (refused, not truncated).
- U7 absence never reads as legacy: for each `A` and `M` reader, a tombstoned
  subject is not treated as legacy, and a deleted row without a tombstone
  denies.
- U8 chain from baseline: each `C` guard passes from a retained root or
  tombstone and denies when the baseline is missing or its signature is
  wrong.
- U9 publisher charge: a peer relay charges the peer; reclaim refunds it; a
  mandatory relay never charges the peer; a peer at 4 MiB gets 429 on new
  ordinary changes while the owner still succeeds.
- U10 lifetime caps: after reclaim, a family at its `L` cap admits new work.

### Installed PostgreSQL

Gated by `MYCELIAL_RECOVERY_RELAY_RECLAIM_INTEGRATION=1`, run locally on the
Linux compatibility VM like the ticket 48 cases.

- I1 fill control storage to the `rate_limited` refusal with delivery
  events (accounting enrolled), run reclaim, then admit new ordinary owner
  work and a new peer event.
- I2 the same with custody stopped during reclaim: nothing reclaimed, work
  stays refused; start custody: reclaim proceeds.
- I3 source exit after the reclaim commit and before the ticket 44 terminal;
  restart publishes it; no double refund.
- I4 one peer fills its 4 MiB publisher quota; the owner and another peer
  still get ordinary work.
- I5 restore after reclaim: the restore reader authenticates every chain from
  custody; counts and quarantine are unchanged.

## Exit

Every capture scope stays uncovered. `coverageScopes` stays empty, and
restored work stays quarantined (tickets 49 and 50). The user
answered sections 6 and 7 on 2026-12-28 (see Approval).
