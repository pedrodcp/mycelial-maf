# 62: Reclaim the control storage held by published capture relays

Type: task
Status: done
Blocked by: 48
Milestone: M5
Updated: 2026-12-28
PR: [#69](https://github.com/pedrodcp/mycelial-maf/pull/69), [#71](https://github.com/pedrodcp/mycelial-maf/pull/71), [#75](https://github.com/pedrodcp/mycelial-maf/pull/75), [#78](https://github.com/pedrodcp/mycelial-maf/pull/78), [#79](https://github.com/pedrodcp/mycelial-maf/pull/79), [#81](https://github.com/pedrodcp/mycelial-maf/pull/81), [#84](https://github.com/pedrodcp/mycelial-maf/pull/84), [#87](https://github.com/pedrodcp/mycelial-maf/pull/87), [#88](https://github.com/pedrodcp/mycelial-maf/pull/88), [#89](https://github.com/pedrodcp/mycelial-maf/pull/89), [#90](https://github.com/pedrodcp/mycelial-maf/pull/90), [#91](https://github.com/pedrodcp/mycelial-maf/pull/91)

**What to build:** Capture relays hold control storage for the life of the
agent, and no ticket reclaims it. The ticket 48 code review found this as a
design risk (R-4 in [48-code-review.md](../reviews/48-code-review.md)). The
[delivery matrix](../48-delivery-matrix.md), decision 42, records the bound.
Ticket 49 ([49](49-recovery-epoch-linkage-and-reconciliation.md)) links epochs
and reconciles restored state. It doesn't compact or delete relays.

1. Every relay permanently charges control storage. `DeliveryCapture.save`
   (`src/mycelial/services/recovery_delivery_changes.py`) charges
   `RELAY_BYTES` (32 KiB) for each delivery relay. The ticket 44, 46 and 47
   families charge the same 32 KiB (`recovery_accounting_changes.py`,
   `recovery_child_changes.py`, `recovery_session_changes.py`). Relay rows are
   immutable. Their migrations (for example `v0081_delivery_changes`) refuse
   `DELETE` and `TRUNCATE`, the runtime role has no `DELETE`, and no path
   refunds the charge.
2. Ordinary work stops at the control limit. `CONTROL_LIMIT` in
   `src/mycelial/services/store.py` is 124 MiB, about 3,968 relays shared by
   every capture family and control record. With accounting enrolled, a
   delivery transaction also writes a 32 KiB ticket 44 relay. An agent can then
   receive about 990 events or make about 660 outbox sends in its lifetime.
   After that, ordinary changes are refused with `rate_limited` (429).
   Mandatory stops and expiries use the 4 MiB safety reserve and then commit
   with sticky gaps. `docs/toolchain/services.md` (delivery section) documents
   the bound.
3. An authenticated peer can exhaust the budget for everyone. Relay bytes are
   charged to the shared control budget (`charge`), never per publisher
   (`charge_publisher` is unused by every relay family). A peer that stays
   within its delivery limits (1,000 unprocessed inbox rows) can still send
   about 990 events, or more `work.request` messages over time, and push the
   agent to `CONTROL_LIMIT` permanently. Ordinary work is then refused for
   every principal, the owner included, until relay storage is reclaimed.
   The [Standards/Spec review](../reviews/48-standards-spec-review.md) found
   this (S-2). Ticket 48 keeps the charge unchanged (matrix decision 43).

## Blocks

First recorded by the coordinator under the user's "go with your
recommendation" rule (matrix decision 43). At triage on 2026-11-23 the user
made this issue a formal blocker of these qualification tickets; each one's
`Blocked by` line and map row name 62:

- [37: Verify hostile-input and Linux isolation boundaries](37-hostile-input-and-isolation-qualification.md):
  a hostile admitted peer must not deny ordinary work to other principals.
- [38: Measure the three 50-agent workload runs](38-fifty-agent-measurements.md):
  the lifetime bound caps the measured workload.
- [39: Complete the two-hour soak](39-two-hour-soak.md): retained state must
  not grow without bound.

## Scope

Proposed scope, to confirm at triage: every capture family below is in
scope, because all of them charge the one shared control budget per relay.
Reclaiming only the ticket 44–48 families would leave the others' charges
growing. Each module charges a fixed relay size through `store.charge` in the
owning transaction. A grep of `src/` at the ticket 48 head finds no
`DELETE FROM control.recovery_*` statement, no runtime `DELETE` grant on a
recovery table and no negative `charge` for relay bytes, so every charge
below is permanent. (Retention refunds in `recovery_retention_quota.py`
return payload and metadata bytes, not relay bytes; they charge one or two
ticket 44 relays themselves.)

| Module (`src/mycelial/services/`) | Relay charge per change | Permanent |
| --- | --- | --- |
| `recovery_accounting_changes.py` (ticket 44) | 32 KiB (`RELAY_BYTES`) | Yes |
| `recovery_child_changes.py` (ticket 46) | 32 KiB | Yes |
| `recovery_session_changes.py` (ticket 47) | 32 KiB | Yes |
| `recovery_delivery_changes.py` (ticket 48) | 32 KiB | Yes |
| `recovery_accounting.py` (allocation) | 16 KiB plus `ALLOCATION_BYTES` | Yes |
| `recovery_action.py` | 16 KiB (ordinary and safety) | Yes |
| `recovery_action_changes.py` | 16 KiB | Yes |
| `recovery_allocation_claim.py` | 16 KiB (`CLAIM_RELAY_BYTES`) | Yes |
| `recovery_allocation_task.py` | 16 KiB (safety) | Yes |
| `recovery_authority.py` | 16 KiB | Yes |
| `recovery_collection.py` | 16 KiB plus `ORIGIN_BYTES` | Yes |
| `recovery_consent.py` | 12 KiB (safety) | Yes |
| `recovery_derived_collection.py` | 96 KiB plus `ORIGIN_BYTES` | Yes |
| `recovery_file_collection.py` | 32 KiB | Yes |
| `recovery_file_staging.py` | 24 KiB | Yes |
| `recovery_membership.py` | 16 KiB (safety) | Yes |
| `recovery_received_collection.py` | 64 KiB, plus 4 KiB at first enrollment | Yes |
| `recovery_task_derivation.py` | 96 KiB plus `ORIGIN_BYTES` | Yes |
| `recovery_work.py` | 24 KiB | Yes |
| `recovery_worker_checkpoint.py` | 24 KiB | Yes |
| `recovery_worker_launch.py` | 32 KiB, or 96 KiB for a recoverable launch | Yes |
| `recovery_worker_session.py` | 24 KiB | Yes |
| `recovery_worker_stop.py` | 24 KiB (safety) | Yes |

"Safety" charges may use the 4 MiB reserve above `CONTROL_LIMIT`. The list
was built from the `*RELAY_BYTES` constants and their `charge` calls. A
family added later that charges relay bytes is in scope too.

## Triage decisions (2026-11-23)

Made by the user at triage. At the Q7 nominal rate (about 0.2 events per
second per agent), the current bound runs an agent out of control storage in
roughly 35–80 minutes, and one peer aiming events at a single agent does it in
about 100 seconds. So tickets 37, 38 and 39 cannot pass without this issue.

1. **Fair share: charge the publisher too.** Each relay's bytes are charged
   to the authenticated publisher's existing quota (`charge_publisher`, 4 MiB
   control per publisher) as well as the shared `CONTROL_LIMIT`. Reclaim
   refunds both. A noisy peer then exhausts only its own share. 4 MiB holds
   about 128 relays, so this works only together with decision 2. Proposed,
   not yet decided: relays with no peer publisher (owner and local
   transitions) charge only the shared budget; confirm with the user when the
   matrix is frozen.
2. **Reclaim: delete a local relay once custody holds it.** A relay may be
   deleted, and its bytes refunded, once its terminal is durably published to
   independent custody and no gap or pending intent names its row. This does
   not wait for ticket 49. Growth on the custodian side belongs to ticket 49's
   baseline/epoch work (see its comments).
3. **Blockers:** 62 blocks 37, 38 and 39 formally. The ticket no longer waits
   for 49, because decision 2 doesn't need a baseline.

The relay family table under Scope stays as proposed. The implementing agent
confirms each family's custody publication path in its matrix.

## Acceptance criteria

- [x] Before any deletion code, show for every family in the Scope table that
  restore and the control backups (ticket 30 `control-vNN`) never treat a
  local relay as the only proof of a change once custody holds its terminal.
  Record it in a matrix. If any family's restore or backup depends on its
  local relay, stop and ask the user before changing that family.
- [x] Decide, with the user, whether relay bytes also need a per-publisher
  bound (or another fair-share rule), so one admitted peer can't exhaust the
  shared control budget (item 3). Record the decision and its reason here.
- [x] Decide, with the user, how relay storage is reclaimed: compaction after
  a qualified baseline or epoch rollover (ticket 49), deletion of published
  relays whose terminals are covered by custody, or a smaller retained form.
  Record the decision and its reason in this issue. Restore must stay
  fail-closed: a relay is never reclaimed while it's the only proof of a
  change, while its terminal is unpublished, or while a gap names its row.
- [x] Reclaim through a closed, typed, bounded operation that keeps the
  immutability triggers and grants for every other path. Refund only the bytes
  of the reclaimed relays, under the storage lock, with ticket 44 accounting
  for the release. Never refund a queue slot or a spent identity.
- [x] The custodian and the restore reader still authenticate every remaining
  chain: a reclaimed prefix is replaced by authenticated baseline evidence, never
  by an unauthenticated gap in history.
- [x] Tests: unit tests for normal reclaim, custody outage, interrupted reclaim,
  exact retry and a forged or premature reclaim. Each security test must fail
  before its code exists. Add installed PostgreSQL cases that fill control
  storage, reclaim and admit new ordinary work, gated like the ticket 48 cases.
- [x] Run the native checks listed in `AGENTS.md`, and record the exact
  commands and results. Every capture scope stays uncovered, and restored work
  stays quarantined (tickets 49 and 50).

## Answer

- `RelayReclaimer` (`src/mycelial/services/recovery_relay_reclaim.py`) looks for old
  relays every 10 seconds. It asks custody for the exact terminal of each relay, and
  then `control.reclaim_relays` deletes one bounded batch. That function belongs to
  a role that can't log in. The runtime role can only execute it.
- Only the bytes of the deleted relays come back. The refund is one ticket 44 change,
  and an interrupted batch continues with the same operation.
- A closed item keeps one signed 2 KiB marker, not a gap. The guards and the restore
  reader authenticate it. The custodian keeps its whole chain.
- A relay that a peer causes counts against the 4 MiB limit of that peer until it is
  reclaimed. An own relay counts against the shared limit only.
- `test_recovery_delivery_reclaim_postgres.py` and `test_recovery_relay_reclaim_postgres.py`
  fill the control storage, reclaim, and then admit new work.
- Each pull request (69, 71, 75, 78, 79, 81, 84, 87, 88, 89 and the later ones) records
  its own commands and results.

## Known limits

- Blocks, removals, revocations, consent withdrawals, retention limits and deletion
  proofs are never deleted.
- A continued worker job keeps its first and last channel relay. An allocation with
  stricter limits keeps its last limit relay.
- A kind waits for a batch of 32 relays (8 for a worker launch), so some old relays always remain.

## Comments

- 2026-11-23: Split from the ticket 48 code review (R-4). The relay charge is
  unchanged in ticket 48. No implementation started.
- 2026-11-23: The ticket 48 Standards/Spec review (S-2, S-8) added the peer
  exhaustion risk (item 3), the "Blocks" note for tickets 37, 38 and 39
  (matrix decision 43) and the scope table of every relay capture family.
- 2026-11-23: Triaged with the user: publisher charge, deletion once custody
  holds the terminal, and formal blocker of 37, 38 and 39 (see Triage
  decisions). Status `ready-for-agent`; blocked by 48 only.
- 2026-12-28: Phase A is done. The [reclaim matrix](../62-reclaim-matrix.md)
  answers criterion 1, and the user approved its full design. Next: work package
  WP0, then the family packages. No code exists yet.
- 2026-12-28: WP0 adds the shared reclaim base (schema 82). It deletes nothing
  yet: every relay kind is refused until its family package lands with its own
  tests. The matrix section "WP0 as built" lists the differences from the design.
- 2026-12-28: WP1 enables reclaim for delivery relays (schema 83). The other
  families still refuse. The matrix section "WP1 delivery as built" lists the
  differences from the design.
- 2026-12-28: WP2a enables reclaim for the storage and publisher totals (schema
  85). Goal, capacity and allocation relays still refuse. The matrix section
  "WP2a storage totals as built" lists the differences from the design.
- 2026-12-28: WP2b enables reclaim for goal, capacity and allocation limit relays
  (schema 87). The latest relay of a finished goal stays, so criterion "one small
  marker per closed item" is still open for goals.
- 2026-12-28: WP3a enables reclaim for child-task relays (schema 88). The latest
  relay of a row, and the latest delegation relay of an attempt, stay.
- 2026-12-28: WP3b enables reclaim for approval, claim, disclosure and work
  attempt relays (schema 89). A relay that its owner names stays, and so does each
  broker action relay.
- 2026-12-28: WP4a enables reclaim for session relays between the root and the
  head of a job (schema 90).
- 2026-12-28: WP4b enables reclaim for old channel generations of a worker job
  (schema 91). Launch, checkpoint and stop relays stay.
- 2026-12-28: WP5a enables reclaim for authority and coordinator fence relays
  (schema 92). A relay that blocks or revokes stays, and so does the latest one.
- 2026-12-28: WP5b enables reclaim for old membership approvals of a network
  (schema 93). A suspension, a removal and the latest relay stay.
- 2026-12-28: WP6a replaces the relays of an ended allocation with one signed
  2 KiB marker (schema 94). An allocation that can still change keeps each relay.
- 2026-12-28: WP6b replaces the claim and observation relays of an observed action
  with one marker (schema 95). An action without a published result keeps both.
- 2026-12-28: WP7 deletes replaced consent grants (schema 96) and the collection
  relays of removed content (schema 97).
- 2026-12-28: WP4c replaces the stop relay of a finished worker job with one marker
  and deletes its launch, channel and checkpoint relays (schema 98).
- 2026-12-28: WP4d replaces the acceptance relay of a closed task with one marker
  (schema 99).
- 2026-12-28: The last relay of a closed action or child item is replaced by one
  marker (schema 100). Denials and revocations keep their relay. Goals keep their
  last relay.
- 2026-12-28: The acceptance of a peer's request, and the relays of content that a
  peer sends, now count against that peer's own limit until they are reclaimed.
- 2026-12-28: One marker replaces the relays of a finished decision job (schema
  101). A continued worker job keeps its root and its head.
- 2026-12-28: One marker replaces the last relay of a finished goal without a held
  step (schema 102).
