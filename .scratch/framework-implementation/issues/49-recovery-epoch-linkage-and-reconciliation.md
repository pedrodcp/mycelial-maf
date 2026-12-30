# 49: Link capture epochs and reconcile restored state

Type: task
Status: done
PR: [#131](https://github.com/pedrodcp/mycelial-maf/pull/131)
Blocked by: 31, 41, 42, 43, 44, 45, 46, 47, 48
Milestone: M5
Updated: 2026-12-30

**What to build:** Integrate the completed scope producers with trusted fenced
baseline/epoch linkage, complete latest-state replay and authenticated live
reconciliation. Preserve the existing ticket31 baseline capture/retrieval and
passive projection; do not enable fresh restored work.

## Finite exit criteria

- [x] Freeze a protocol/state-machine and transition matrix for qualified epoch activation, independently registered fenced baseline, definite-abort evidence and linked rollover. Bind authority, stream, epoch, capture/build/schema versions and independently monotonic floors. Resolve material protocol choices before dependent implementation.
- [x] Integrate all eight completed matrices from41–48. Attest coverage only when their exact source versions, baseline and required contiguous history agree; missing enrollment, omitted path or unresolved completeness gap stays quarantined.
- [x] Implement and qualify activation, source restart, abort/uncertain-commit and rollover paths; no backup key or source-local outbox can substitute for independent current custody or authorize epoch reset.
- [x] Complete typed latest-state replay for the fixed eight-scope transition matrix, including delayed terminals already in the baseline, pending-at-cut intents, legacy missing facts, private payload loss and original restrictive bounds. Preserve atomic replacement, accepted-head anti-rollback, usage, spent identities, holds and tombstones.
- [x] Authenticate bounded live identity/membership, original-owner/configuration-copy permission, supervisor, allocation, child and external-effect queries through separate protected reconciliation authority. Retain exact identities, source pins, freshness and uncertainty; unavailable/contradictory outcomes do not establish non-execution or free capacity.
- [x] Through public/operator/installed compatibility seams, verify real baseline/source-volume loss, custody outage/restart, missing/corrupt/old/wrong-authority/epoch evidence, concurrent source/replay activity and failed target publication. Measure control RPO/read-only RTO separately from live reconciliation duration.
- [x] Publish exact commands/configuration/results/durations/skips and Standards/Spec review. Leave service dispatch/egress disabled and no restored fresh operation enabled; ticket50 alone changes that boundary.

## Verification scope

This integrates the deferred completeness/latest-state/live-reconciliation
slices of A55, A77 and A82. It does not independently pass those acceptance IDs
or any later qualification gate. The existing basic fenced baseline in31 is
retained; qualified epoch linkage and integrated reconciliation are the new exit.

## Design basis

- [Ticket31](31-quarantined-control-restore.md), [design](../31-design.md), [inventory](../31-source-coverage.md).
- Scope tickets [41](41-recovery-deletion-capture.md), [42](42-recovery-revocation-capture.md), [43](43-recovery-fencing-capture.md), [44](44-recovery-accounting-capture.md), [45](45-recovery-action-capture.md), [46](46-recovery-child-capture.md), [47](47-recovery-session-capture.md), [48](48-recovery-delivery-capture.md).
- [Approved specification](../../framework/spec.md), [operations](../../framework/implementation-and-operations.md), [traceability](../../framework/traceability.json), [ADR0002](../../../docs/adr/0002-independent-recovery-evidence.md).

## Answer

A planned stop now moves a source to a linked capture epoch. The custodian signs the end of the
old epoch and the start of the new one from a fenced baseline. The stop settles intents that never
committed, closes the gaps that the baseline replaces, and names the scopes that are covered again.
A restore replays every scope to the latest signed state and compares open items with live answers.
It enables no restored work; that is ticket 50. The steps are in `docs/recovery.md`, the protocol
is in the [matrix](../49-epoch-matrix.md), and the proof is in the
[validation record](../49-validation.md).

## Comments

- 2026-11-17: User-authorized split from31; breakdown shown before file creation. Deliberately follows producer tickets to avoid cyclic epoch/coverage prerequisites. No implementation started.
- 2026-11-23: Ticket 48 decision 44 ([matrix](../48-delivery-matrix.md)): a V3 stop committed during a custody outage also sets the ticket 41 sticky record gap, so its redelivery stays refused 503 until this ticket closes that gap. Closing it must let the stop's after-gap receipt (decision 20) be recorded.
- 2026-11-23: Issue [62](62-capture-relay-storage-reclaim.md) triage decision 2 deletes local relays once custody holds their terminals. Bounding the custodian's own journal growth belongs to this ticket's baseline/epoch work.
- 2026-12-29: All blockers are done. Claimed from `56c0892`. The [epoch, replay and reconciliation matrix](../49-epoch-matrix.md) proposes the protocol for exit criterion 1. The owner decided Q1 the same day: gaps close only in a planned stop.
- 2026-12-29: Work package 1a: the custodian seals an epoch and opens a linked one from a fenced baseline. Design change against the first proposal: the sequence continues across epochs and stable IDs keep the first epoch, so no list of old epochs is necessary ([matrix](../49-epoch-matrix.md), section 9). Still open: `abort`, the archive, and the pin change of the source (enrollments still name one epoch), so no installed agent can roll over yet.
- 2026-12-29: Packages 1a, 1b (`abort`), 2, 3, 5 and 6 (without the allocation query) and the first part of 4 are merged (PRs 109 to 121). The first fault tests and times are in the [validation record](../49-validation.md), which also lists what is still open.
- 2026-12-30: All exit criteria are met. See the [validation record](../49-validation.md) and the [review](../reviews/49-standards-spec-review.md). The archive of closed epochs is now [ticket 67](67-archive-closed-epochs.md); the project coordinator chose this split, and the owner can change it.
- 2026-12-30: An independent review found three P2 and three P3 faults and no P1. All are corrected with tests ([review](../reviews/49-standards-spec-review.md)). Done.
- **Known limit:** one custodian holds at most 100,000 records. Closed epochs still count, and a planned stop does not free space. At the limit it refuses new records. Ticket 67 removes this limit for closed epochs.
