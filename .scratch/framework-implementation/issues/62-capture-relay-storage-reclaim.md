# 62: Reclaim the control storage held by published capture relays

Type: task
Status: needs-triage
Blocked by: 48, 49
Milestone: M5
Updated: 2026-11-23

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

Recorded by the coordinator under the user's "go with your recommendation"
rule (matrix decision 43). This issue, or a per-publisher bound on relay
bytes that it designs, must be resolved before these qualification tickets
can pass. Their own `Blocked by` lines are unchanged:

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

## Acceptance criteria

- [ ] Decide, with the user, whether relay bytes also need a per-publisher
  bound (or another fair-share rule), so one admitted peer can't exhaust the
  shared control budget (item 3). Record the decision and its reason here.
- [ ] Decide, with the user, how relay storage is reclaimed: compaction after
  a qualified baseline or epoch rollover (ticket 49), deletion of published
  relays whose terminals are covered by custody, or a smaller retained form.
  Record the decision and its reason in this issue. Restore must stay
  fail-closed: a relay is never reclaimed while it's the only proof of a
  change, while its terminal is unpublished, or while a gap names its row.
- [ ] Reclaim through a closed, typed, bounded operation that keeps the
  immutability triggers and grants for every other path. Refund only the bytes
  of the reclaimed relays, under the storage lock, with ticket 44 accounting
  for the release. Never refund a queue slot or a spent identity.
- [ ] The custodian and the restore reader still authenticate every remaining
  chain: a reclaimed prefix is replaced by authenticated baseline evidence, never
  by an unauthenticated gap in history.
- [ ] Tests: unit tests for normal reclaim, custody outage, interrupted reclaim,
  exact retry and a forged or premature reclaim. Each security test must fail
  before its code exists. Add installed PostgreSQL cases that fill control
  storage, reclaim and admit new ordinary work, gated like the ticket 48 cases.
- [ ] Run the native checks listed in `AGENTS.md`, and record the exact
  commands and results. Every capture scope stays uncovered, and restored work
  stays quarantined (tickets 49 and 50).

## Comments

- 2026-11-23: Split from the ticket 48 code review (R-4). The relay charge is
  unchanged in ticket 48. No implementation started.
- 2026-11-23: The ticket 48 Standards/Spec review (S-2, S-8) added the peer
  exhaustion risk (item 3), the "Blocks" note for tickets 37, 38 and 39
  (matrix decision 43) and the scope table of every relay capture family.
