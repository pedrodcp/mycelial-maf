# Ticket 41: frozen deletion transition matrix

Status: **frozen; user-approved 2026-11-19**. Base: `develop` at `829cf69`.
Implementation: **D1–D16 complete and independently reviewed**.
Current results: [D16 and final verification](evidence/41/record-removal.md).
The tables retain the approved starting state.

This matrix is the finite exit set for [ticket 41](issues/41-recovery-deletion-capture.md).
Anything not listed here needs a separate issue. It grants no epoch/scope coverage
(ticket 49) and enables no restored work (ticket 50).

## Retained ticket 31 evidence (not work to redo)

| Ref | Transition | Owner | Evidence |
| --- | --- | --- | --- |
| R1 | First owner-original inline collection | `OriginStore.register_original` → `OriginalCollectionCapture` | `original_collection_planned/…transaction`, `test_recovery_collection_postgres.py` |
| R2 | Inline derived from committed local-original parents | `register_derived` → `DerivedCollectionCapture` | `derived_collection_planned/…transaction`, `test_recovery_derived_collection_postgres.py` |
| R3 | Revision-scoped original-content floor (inline) | `operator.reconfigure_retention` → `recovery_retention_floor` | `original_retention_floor(_planned)`, `test_recovery_retention_floor_postgres.py` |
| R4 | Inline content expiry obligation + local removal | `RetentionStore.publish_recovery` → `DeletionCapture` | `content_expiry_obligated`, `content_local_removed`, `test_recovery_deletion_postgres.py` |
| R5 | First owner-original file plan + verified availability | `ArtifactStore.put` → `FileCollectionCapture` | `file_collection_planned/available`, `test_recovery_file_collection_postgres.py` |
| R6 | Unchanged first-available file removal | `ArtifactCleanup` + file removal publisher | `test_recovery_file_removal_postgres.py` |
| R7 | Worker checkpoint state removal | `recovery_worker_checkpoint` | `worker_checkpoint_state_removed`, ticket 31 follow-up PR #40 |

## Approved finite entries (starting state)

Each row needs: independent intent before mutation, atomic owning SQL + relay,
terminal before acknowledgement or dependent fresh use, and mandatory
denial/expiry that still runs during a custody outage, with pending proof explicit.

### Group 1: files, staging and removal

| ID | Transition | Owning boundary | Dependent guards | Starting state |
| --- | --- | --- | --- | --- |
| D1 | Retention floor shortening a **file-backed** original's effective bound | `reconfigure_retention`; `zz_pin_file_origin_floor` trigger | `ArtifactStore.manifest/open`, per-chunk guard, `RetentionLedger.bound` | R3 capsule binds inline originals only; file bounds change in SQL without capture |
| D2 | First-file staging **failed** (checksum/size/IO) after a plan | `ArtifactStore.put` failure path (`state='failed'`) | Plan reuse on retry; `require_file_collection_publication` | Plan stays unterminated; no terminal abort/failed record |
| D3 | Staging **abandoned** (reservation past `due_by`) | `ArtifactStore.reconcile` | Same as D2 | Not captured |
| D4 | Removal of failed/receiving staging files | `retention_cleanup` kind `artifact` (receiving/failed) + `ArtifactCleanup` | Restore file projection | Not captured |
| D5 | Removal of available files outside R6 (floor-shortened, derived, received-backed) | `ArtifactCleanup.clean` | Restore file projection | Only R6's unchanged first-available case is published |

### Group 2: provenance and first-retention bounds

| ID | Transition | Owning boundary | Dependent guards | Starting state |
| --- | --- | --- | --- | --- |
| D6 | Task-derived registration | `OriginStore.register_task_derivation` (`result_export`) | `describe/load/read`, work/broker/planner resolution | **Fails open at the direct `OriginStore` seam:** skips `require_collection_profile` and writes uncaptured content under a journal profile. `result_export` already refuses first (`received_capture_unavailable`) |
| D7 | Received artifact first collection | `ReceivedArtifacts.receive` | `open_for_task`, `bound_input`, worker staging | Fails closed: `received_capture_unavailable` |
| D8 | Transitive derived (derived/file/received/task parents) | `register_derived` → `DerivedCollectionCapture` | As R2 | Fails closed: `source_evidence_missing` |
| D9 | Configuration-body first bound | `ConfigurationRetention.bind`; `pin_configuration`/`retain_configuration_clock` | Configuration claim/read/export, recipient copy checks | Not captured |
| D10 | Event-source configuration first bound | `EventSourceRetention.bind`; `pin_event_configuration` | Event schema/require | Not captured |
| D11 | Network configuration first bound (network authority) | `network_configuration_retention` writers | Network claim/copy checks | Not captured |
| D12 | History first bound | `retain_first_history`/`pin_history` on commands, disclosure decisions/offers/sends, inbox, outbox, membership events/reasons, work attempts | `history_available/require_history` | Not captured |
| D13 | Payload first bound | Owning stores of work requests, task inputs, worker results, checkpoints, plan bodies, broker actions/results, validations, command/safety results, performance, observations | Their read/resolution guards | Not captured |

### Group 3: consent, denials and physical removal

| ID | Transition | Owning boundary | Dependent guards | Starting state |
| --- | --- | --- | --- | --- |
| D14 | Consent change (allow/revoke control retention) | `OriginStore.set_consent` | `describe/load/read`, export/backup eligibility | Not captured; plain CAS UPDATE |
| D15 | Restrictive floor/access denial from consent revocation | `set_consent` + retention SQL | Disclosure, manifest/open, export | Not captured |
| D16 | Physical-removal obligation and completion for each remaining SQL cleanup kind: `work_request`, `task_input`, `worker_result`, `plan_body`, `broker_action` (with its bound `broker_result`), `work_attempt`, `validation`, `disclosure_decision`, `disclosure_send`, `disclosure_offer`, `membership_event`, `membership_reason`, `command_result`, `safety_result`, `performance`, `inbox`, `outbox`, `configuration_body`, `event_configuration`, `network_configuration` | `control.retention_cleanup` loop; `RetentionStore._poll_local`; configuration cleanup | Restore denial/retention projections | Only `registered_content` (R4), files (R6) and the SQL `checkpoint` kind (`payload.worker_checkpoints`, R7) are published |

## Proposed slice order

1. **D6 fail-closed guard first** (one line; strengthens, never weakens), then D6 capture.
2. D14/D15 consent: small surface, unblocks backup/export eligibility.
3. D2/D3/D4 staging terminals and removal; then D1 and D5.
4. D8, then D7 (received depends on transitive provenance).
5. D9–D13 first bounds, using one closed `first_retention_bound` capsule with an enumerated `recordKind` from the fixed retention catalogue.
6. D16 removal, using one closed `record_local_removed` capsule over the same enumerated kinds.

## Implementation progress, 2026-11-20

The matrix above records the frozen baseline. This section records later progress.

- D6 remains implemented. The disclosure deadline correction is commit `50c20e7`.
- D14/D15 now capture consent CAS operations and enforce grant publication.
  Local denial retains an explicit capture gap during custody failure.
  File-only enrollment also prevents profile-removal bypass.
  [Evidence](evidence/41/consent.md): 11 installed Linux checks pass.
  Both independent reviews confirm the quota-boundary correction.
- D2/D3/D4 now record each staging attempt, actual failure, and completed namespace removal.
  [Evidence](evidence/41/file-staging.md): ten installed Linux checks pass.
  Both independent reviews confirm the correction, with no remaining findings.
- D1 now captures explicit original-file floors and preserves restrictions at full source quota.
  [Evidence](evidence/41/file-floor.md): four installed Linux checks pass after review corrections.
  Both independent reviewers confirm the correction, with no remaining findings.
- D8 now captures local derived, file, and task-derived ancestry.
  [Evidence](evidence/41/transitive.md): five installed Linux checks pass.
  Both independent reviews report zero findings for that local slice.
- D7 and the received D8 parent path now capture task-bound received files.
  [Evidence](evidence/41/received.md): six installed capture/fault cases pass across corrected cohorts.
  Two installed worker compatibility checks also pass, including the original regression.
  Both independent reviewers confirm all corrections, with zero remaining or new findings.
- D5 passes nine installed cases, including derived-source copies, expiry, full quota, historical publication, and profile omission.
  Both independent reviewers confirm all corrections, with zero remaining or new findings.
- D9–D13 and D16 remain pending. The closed first-bound schema draft adds no active capture path.

## Verification seam

Same as ticket 31: installed SDK/CLI on the real-PostgreSQL/custody compatibility
harness (`tools/recovery_*_fixture.py`), opt-in `MYCELIAL_*_INTEGRATION=1`
Linux cases. Current component checks use the existing Ubuntu ARM64 compatibility VM. Each entry
covers: normal, unavailable custody, interrupted SQL/publication, exact
retry/restart, concurrent conflicting use, and source-loss.

## Decisions (2026-11-19, user)

- Matrix D1–D16 approved as written as the finite exit set.
- `register_task_derivation` fails closed with a typed 409 while a journal profile is configured, until D6 capture lands.
- D12/D13/D16 use one closed capsule per phase (`first_retention_bound`, `record_local_removed`) with an enumerated `recordKind`.
- 2026-11-19 review correction (no scope change): D6 exposure narrowed to the direct seam; D16 drops `checkpoint` (already R7) and folds `broker_result` into its `broker_action` binding.
- 2026-11-19 D6 design (user): the first task-derivation plan pins the observed task-input clocks, delete-by and a provenance digest (no payload) in custody before SQL, marked parent-uncaptured so restore keeps the parent quarantined; D13 `task_input` later upgrades it. Explicit sources follow the derived rule: captured local original or completed file collection, else `source_evidence_missing`. `result_export` stays refused until worker-result capture (D13).

D9 now pins configuration first clocks before independent intent, commits body/completion atomically,
and requires signed publication for reads and private backup export.
[D9 evidence](evidence/41/configuration-bound.md) covers eight installed cases across corrected cohorts.
Registered baseline compatibility, backup expiry, and cross-family profile omission receive explicit corrections.
D10–D13 and D16 remain unfinished.

D10 now captures event configuration through the separate privileged operator producer.
Runtime reads and operator acknowledgements require actual signed publication.
[D10 evidence](evidence/41/event-bound.md) covers eight installed cases, including both reproduced review defects.
Both independent reviewers confirm the producer and first-enrollment corrections through `a435fa0`.
D11–D13 and D16 remain unfinished.

D11 now captures network copy first bounds after actual owner claims.
[D11 evidence](evidence/41/network-bound.md) records seven installed cases across four cohorts.
Both independent reviews report zero findings through `92660ab`.
D12, D13, and D16 remain unfinished.

D12 now captures command/safety, disclosure, delivery, membership, and requester history.
[History evidence](evidence/41/history-bound.md) records installed red/green cases and 498 passing native tests.
Both independent reviews confirm all corrections through `d3675dd`.
D13 and D16 remain unfinished.

D13 now captures explicit payload owners and exact true task-input ancestry.
[Payload evidence](evidence/41/payload-bound.md) records eleven installed cases and reproduced corrections.
Both independent reviews confirm zero findings through `85a77d9`. D16 remains unfinished.

## Finite exit complete, 2026-11-20

D1–D16 complete their component implementation, installed verification, and independent reviews.
[D16 evidence](evidence/41/record-removal.md) maps all 20 SQL primary kinds.
The original regression passes again after the final implementation.
The retained historical progress entries describe earlier checkpoints.
No complete scope, epoch, restored work, workload, or release gate is claimed.
