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

## Acceptance criteria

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
