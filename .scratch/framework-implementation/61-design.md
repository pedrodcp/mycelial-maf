# 61: Checkpoint restriction capture design

Status: implemented; see "As built". Scope: `deletion` for both changes (user decision, 2026-12-28).

## Change 1: shortened bound

The durable record already exists. `operator.reconfigure_retention` reserves an
`original_retention_floor` intent before the SQL, applies the decrease with a sticky gap
during custody outage, and publishes the terminal. It names the knowledge class and its
new maximum. The checkpoint projection ignores it today, and K1 does not wait for it.

- **Projection:** bound each checkpoint by `createdAt + maximumSeconds` for every knowledge floor whose
  terminal follows the creation's intent. Every checkpoint that existed at the SQL decrease satisfies
  that order. A checkpoint created after the decrease already has the shorter bound, so the rule
  never lengthens a bound and never needs a policy revision, which a W2 state does not carry.
  This covers rows from the baseline and rows added after it.
- **K1:** refuse a continuation while `control.file_floor_capture_pending(NULL)` is true.
- **No enrolled floor producer:** a decrease then has no record. Set the existing sticky
  `recovery_file_floor_health` gap when captured checkpoints exist.

## Change 2: quarantine

No record exists. Add one closed capsule, `worker_checkpoint_quarantined`, on family `worker_checkpoints`.

- Facts: provider agent, checkpoint, job, creation record hash, state digest, reason
  `source_evidence_missing`, observation time. One transaction ID for each checkpoint.
- The creation is ticket 31's `worker_checkpoint_created` or a W2 `checkpoint_saved` change, as for K4.
- The sweep reserves the intent before its SQL. The quarantine and one immutable relay row commit together.
  During custody outage the quarantine commits with a sticky gap.
- The live quarantine already denies K1 (`require_not_quarantined`).
- The custodian and the restore reader join the creation, as `_checkpoint_removal_parent` does.
  The projection adds the `retention_quarantine` row and nothing else.

## Order

1. Migration after the newest head on `develop` (ticket 62 adds migrations too), and its backup table set.
2. Failing tests, then change 1, then change 2, then PostgreSQL cases and an independent review.

## As built

The independent review changed four points of this design:

- **K1 check.** `file_floor_capture_pending(NULL)` is sticky and ignores the content class, so one outage would
  stop every continuation for good. `control.checkpoint_bound_pending(id)` asks only for this checkpoint's gap or
  an unpublished knowledge floor.
- **Gap for each checkpoint.** `recovery_checkpoint_bound_gaps` replaces the shared file-floor gap. A trigger adds
  the row when a captured `delete_by` changes without a reserved knowledge floor. The migration adds rows for
  bounds that an older schema shortened.
- **Outage.** The quarantine commits alone, without a relay or a charge. A charge needs custody too, so it waits.
  The missing relay is the durable gap; the later relay
  keeps `capture_gap=true`.
- **Clock.** The intent leaves out `quarantinedAt`, because the SQL row does not exist yet. The terminal seals it.

The 30 second sweep leaves a captured checkpoint to the 1 second evidence task once. If it finds the same
checkpoint again, it quarantines it itself.
