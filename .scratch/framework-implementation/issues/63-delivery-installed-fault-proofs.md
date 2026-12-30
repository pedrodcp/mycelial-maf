# 63: Add the installed delivery proofs that are unit only

Type: task
Status: done
Blocked by: 48
Milestone: M5
Updated: 2026-12-30

**What to build:** Ticket [48](48-recovery-delivery-capture.md) verified every
delivery matrix row with unit tests. Some proofs have no installed
PostgreSQL/Keycloak case, because no installed fault seam or fixture exists for
them. The [validation record](../48-validation.md) ("Not done or uncertain")
and the [delivery matrix](../48-delivery-matrix.md) list them. This ticket adds
the seams and the installed cases. It changes no capture behaviour.

## Unit-only proofs

1. V1 event from a peer publisher: needs an installed peer publisher fixture.
2. V1 concurrent last-publisher slot: needs a fault seam that orders two
   processes.
3. V2 lost 202 reply and duplicate `messageId` race: needs a client-side
   fault seam.
4. V3 `task.cancel` during a custody outage: its redelivery stays refused
   under matrix decision 44, like the withdrawal case.
5. The after-gap receipt of decision 20 when only the delivery capture fails:
   an installed custody outage always sets the ticket 41 record gap too.
6. X1 restart in the middle of an adoption sweep: one sweep covers 128 inbox
   rows per call.
7. Q2 deletion report, Q3/Q4 lost stop-send reply and X4 requester restore:
   need a server-side stop-send fault seam, a deletion-report fixture and a
   requester restore fixture.

## Finite exit criteria

- [x] Add the installed seams or fixtures that items 1–7 need, as test tools
  only, with no new production path.
- [x] Add one installed case for each item, gated by
  `MYCELIAL_RECOVERY_DELIVERY_INTEGRATION=1`, or record why an item cannot
  have one.
- [x] Run the cases on the `mycelial-qualification` Linux VM and record exact
  commands, configuration, results and durations in `48-validation.md`. (That
  VM does not exist any more. The cases ran in a Linux x86-64 container.)

## Answer

Each of the seven items has at least one installed case. No `src` file changed.
Commands, results and limits: [validation record](../48-validation.md#ticket-63-the-proofs-that-were-unit-only).

PR: [#149](https://github.com/pedrodcp/mycelial-maf/pull/149)

## Comments

- 2026-11-23: Split from ticket 48 exit criterion 3 by the user's choice to
  close ticket 48 after PR #52. No implementation started.
- 2026-12-30: Done. See the answer above.
