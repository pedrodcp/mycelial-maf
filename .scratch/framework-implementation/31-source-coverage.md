# Ticket31: retained capture inventory and deferred ownership

Status: no scope declared covered; conservative restore slice implemented; broader validation limits recorded. Updated2026-11-17.
The user redirected31 to safe read-only/quarantined restore. This document is a
fixed inventory and follow-up routing map, not an instruction to add more capture
families within31. Existing finished guards and their component evidence remain.
The retained final worker slice has historical4/4 component evidence and completed review; broader current regression failures remain unresolved. No unfinished capture slice was added during closeout.

## Active boundary and criterion status

| Boundary | Status | Deferred owner |
| --- | --- | --- |
| Isolated authenticated passive restore; old credentials denied; missing payloads explicit | Met; final-image quarantine suite passed | Final verification stays31 |
| Apply available current denial/deletion/fencing evidence while incomplete histories deny fresh work | Partially met through conservative denial; all eight scopes remain uncovered |41–48; integrated closure49 |
| Basic independent fenced baseline and existing passive typed projections | Met for recorded component slice; not qualified epoch/latest state |49 |
| Actual disk-loss/control-RPO/read-only-RTO and local fault/restart validation | Final-image disk-loss passed: control RPO2.987445s / read-only RTO13.594212s; broad local cohort recorded118passed/10failed/3errors/0skipped; separate serial diagnostics6passed/6failed/0errors/0skipped | Final verification stays31 |
| Complete capture, epoch linkage, latest ledgers and live reconciliation | Deferred |41–49 |
| Positive proven-safe restored work | Deferred; fresh work denied |50 |

## Follow-up ownership

| Scope | Finite follow-up |
| --- | --- |
| `deletion` | [41: Complete the remaining deletion capture](issues/41-recovery-deletion-capture.md) |
| `revocation` | [42: Complete the remaining revocation capture](issues/42-recovery-revocation-capture.md) |
| `fencing` | [43: Complete the remaining fencing capture](issues/43-recovery-fencing-capture.md) |
| `accounting` | [44: Complete the remaining accounting capture](issues/44-recovery-accounting-capture.md) |
| `action` | [45: Complete the remaining action capture](issues/45-recovery-action-capture.md) |
| `child` | [46: Complete the remaining child-task capture](issues/46-recovery-child-capture.md) |
| `session` | [47: Complete the remaining session capture](issues/47-recovery-session-capture.md) |
| `delivery` | [48: Complete delivery recovery capture](issues/48-recovery-delivery-capture.md) |
| baseline/epoch linkage, complete latest-state replay and live reconciliation | [49](issues/49-recovery-epoch-linkage-and-reconciliation.md) |
| positive proven-safe fresh work | [50](issues/50-proven-safe-restore-reenablement.md) |

The following fixed inventory is the starting transition list for those tickets.
All coverage claims still require qualified epoch linkage49; none is inferred
from the number of completed components. Partial A55/A77/A82 mappings and final
verification status are in [ticket31](issues/31-quarantined-control-restore.md).

## What completeness means

### Ticket 41 progress, 2026-11-20

The fixed inventory above records the conservative ticket 31 baseline.
Ticket 41 implements D1–D16 from its user-approved finite matrix.
All those implemented rows pass independent Standards and Spec review after corrections.
The source owners now include original-file floors, staging outcomes, available-file removal,
task/received/transitive provenance, and owner consent changes.
The disclosure deadline correction also passes the original installed worker-input regression.

Exact commands, component results, skipped checks, and failed probes remain in the
[ticket 41 execution record](41-execution.md) and [matrix](41-deletion-matrix.md).
D9–D16 also complete component validation and independent review.
See [final D16 evidence](evidence/41/record-removal.md).
No deletion scope, qualified epoch, complete latest-state replay, workload, release, or restored work is claimed.

The custodian currently proves mechanical properties of its own signed prefix:
chain continuity, registered producers, typed intent/terminal pairing, retained
unresolved intents and a fresh challenged checkpoint with accepted head floors.
Its checkpoint reports `coverageScopes=[]` and `stateRoot=None`. A protected
operator can now register an actual fenced control baseline, whose exact hash
is advertised as `baselineHash`; absent registration leaves it null.
`completeThrough` is a contiguous terminal prefix; it does
not prove that every owning SQL transaction or external effect was captured.

Local source enrollment prevents several profile-omission bypasses. It is not a
fenced capture epoch or a baseline of pre-enrollment activity. Legacy records
gain no invented history. A backup, local outbox, signed head or missing row
cannot establish non-execution, unused allowance, stopped work or deletion.

Every covered transition needs a stable typed intent independently durable
before its covered mutation, atomic owning SQL plus bounded immutable relay,
and durable terminal publication before acknowledgement/dependent use. The
owning guard must cover internal callers as well as public callbacks. Mandatory
expiry/denial must still happen when custody is unavailable; its pending proof
remains explicit. Definite-abort, qualified capture-epoch activation and linked
rollover protocols in the design remain unimplemented. Staged baseline capture/registration/retrieval
is implemented separately; it does not complete those protocols or source coverage.

## Scope inventory

| Scope | Owning mutation boundaries | Dependent fresh-use boundaries | Existing captured subset | Missing subset / honest status |
| --- | --- | --- | --- | --- |
| `deletion` | `OriginStore.register_original`, `register_derived`, `register_task_derivation`, `set_consent`; `ArtifactStore.put`, staging/availability and cleanup; `operator.reconfigure_retention`; retention SQL functions/triggers and `RetentionStore._poll_local`; configuration/history/event/body collection and cleanup in their owning stores. | `OriginStore.describe/load/read`; `RetentionLedger.bound`; artifact manifest/open/disclosure and per-chunk guards; registered-content resolution for work/broker/planner/checkpoints; configuration claim/read/export and recipient copy checks. | Typed first owner-original inline collection; inline derived collection from the supported committed local-original parents; revision-scoped original-content retention floors; independently published inline and unchanged first-available-file removal observations; first owner-original file staging plans and verified availability completion. First plans pin original clocks, policy revisions, ancestry and metadata digests. First inline-original content use now authenticates retained receipt pairs, deterministic transaction and exact plan binding; a genuine malformed-marker payload-access red is corrected (two cases, 34.04s) with required-expiry compatibility (three cases, 69.14s). The supported inline-derived family also authenticates its retained pair; its genuine child payload-access red is corrected and original/derived crash/retry/inherited-expiry compatibility passes (four cases, 68.71s). First-file content use authenticates its retained receipt pair and exact plan/completion join; real private-file access via an unsigned marker is corrected (four file source-loss/outage/expiry/denial cases, 103.02s). | File first plans, availability and unchanged first-available-file removal are validated (normal/read-only/SIGSTOP and source-crash retry). File floors, failed staging and broader file removal families remain incomplete. Task/received/transitive provenance, other payload/configuration/history first bounds, consent changes, corresponding floors/denials and physical removal evidence are not a covered family. Post-removal observation does not retrospectively prove pre-removal capture. `deletion` remains uncovered. |
| `revocation` | `operator.revoke_identity`; `NetworkStore.manage` membership lifecycle; `AuthorityStore.observe`, `record_conflict`, `receive_event`; `LiveAuthority.unavailable` and authenticated live observation that can block or restore an observation. Policy/authority changes that invalidate dependent grants must retain their revision dependencies. | `ControlStore.assert_trust/assert_identity_current/authorize`; `LiveAuthority.verify/assert_current`; current policy/approval/owner checks at claims, sends, launches and disclosure. | Typed operator identity revocation with durable pre-RPC enrollment, stable intent, atomic denial/relay and terminal retry. Exact issuer/client/proof/client-key identity remains bound to the real source DB. First network membership management revisions now have typed intent/atomic command-event-relay/terminal barriers, with current approved-use gating; real daemon loss, source exit, concurrent retry and historical SQL rewind characterization are implemented. Retained intent/terminal signatures are verified before fresh-use guards trust source-local progress; the first four-case corrected cohort passes (92.45s). The follow-up bounded per-member history guard also blocks old malformed/pending progress hidden behind genuine later revisions (five cases, 115.92s; focused pre-intent management denial, 24.93s). | Network membership first-change evidence does not establish a pre-enrollment baseline; local blocked/conflict floors still lack recovery capture. Identity capture alone cannot claim all revocation coverage or replace a live IdP/membership query. `revocation` remains uncovered. |
| `fencing` | `Coordinator.acquire` / `recovery_capture.acquire_captured`; coordinator lease renewal and expiry semantics in `renew/fence`; protected operator authority revisions/fencing; capture epoch enrollment and rollover. Worker generations belong to the related `session` scope. | `Coordinator.fence`, `process_one`, `enqueue`, `dispatch_one`; worker/work/broker/planning operations which use the coordinator generation; source epoch/profile guards and restored old-claim invalidation. | New coordinator generation acquisition has independent intent, atomic generation/relay and terminal barrier. Durable enrollment rejects profile omission and actual-DB substitution. All retained coordinator intent/terminal signatures and exact bindings are authenticated in a bounded 1,024-row history guard; real pre-fix upgrade history cannot hide an older malformed terminal behind a valid newer generation (six cases, 88.37s). | There is no frozen versioned contract determining which lease mutations affect recoverable authority, no complete protected operator/epoch transition coverage and no linked capture baseline. Old restored holders are locally invalidated, which is a denial, not stopping evidence. `fencing` remains uncovered. |
| `accounting` | `AllocationStore.allocate`, `claim`, `_close_elapsed`, `observe_acceptance`, `reconcile`; `GoalStore.submit/change/save/advance/expire_due` and allowance renewal; `PlanningStore.begin/activate/prepare_step/abandon_step` and revision attempts; admission, scheduling, worker running/return reservations; `store.charge/charge_publisher` through each owning transaction. | Allocation `_scope` and returned allocation/claim reads; request admission; planning/requester dispatch; scheduling/worker prepare; capacity and storage admission. Closed slots, continuation and renewal depend on the same latest accounting state. | Root `goal_plan` issuance and its cumulative request charge; unchanged initial provider claim; restricted unclaimed elapsed-allocation closure with known first issuance and preserved spent count; first provider callbacks and real configured-provider negative decisions on unchanged captured root claims; first authenticated live open/uncancelled accepted-task observations retaining the original TaskRef/acceptance clock and full charged hold; separately typed parent-linked continuation/settlement transitions with immutable source CAS and authenticated terminal-before-reuse barriers. Publication guards also block allocation/planner capacity reuse until observation terminal custody. Retained first-observation pairs now undergo signature and exact typed transaction/decision validation; a bounded full per-goal scan blocks unsigned local progress before admission/bookkeeping and conservatively retains planner steps. Actual second-allocation acknowledgement under a one-slot limit is reproduced before the correction (71.41s); the two corrected installed cases pass (147.72s). Retained first unclaimed closures now likewise authenticate both signatures and exact typed capsule/transaction/pair across the bounded per-goal history; actual second-allocation bypass is reproduced before correction (81.29s), and all four denial/legitimate-reuse cases pass (280.02s). | Root-side accepted-task lifecycle transitions do not capture owning provider acceptance/session/effect writes; inherited allocations/limits, broader goal/planning changes, task/capacity/storage/publisher accounting and return reservations are not a complete captured ledger. Counters never reset or refund from absence. `accounting` remains uncovered. |
| `action` | `ApprovalStore.propose/change/consume`; `ProtectedBroker.execute/_dispatch/_finish`; disclosure prepare/claim/dispatch and single-use consumption; `ExecutionRecovery.reconcile_action` and durable action decisions. Approval consumption and its claim must remain one atomic capsule. | `ApprovalStore.ready/assert_consumed`; broker `_guard/_before_send` immediately before HTTPS; disclosure `_guard/dispatch`; continuation's complete action-ledger validation. | Combined owner-approved provider acceptance now binds exact original grant before-state and observed consumption/task after-state in one atomic source relay, with action+child custody scopes and original task identity. Four installed normal/revocation/source-exit/actual-expiry/replay cases pass406.13s. First policy-allowed and exact owner-approved broker claims: independent intent, atomic source claim/approval-consumption/relay, terminal before HTTPS and successful claim acknowledgement, and source enrollment rechecks under the owning lock. Actual consumption clocks and after-record hashes remain signed observations. Unknown business effects remain unknown. First captured claimed-action receipts also have typed observation capture and a terminal-before-ack barrier; HTTP success remains unknown business effect. Read-only uncertain inspection is intentionally available. Retained claim pairs are now authenticated before execution-call acknowledgement/dependent use and observation prerequisite use; a real unsigned-marker acknowledgement red is corrected (1 case, 74.45s), with policy/owner-approved destination compatibility (2 cases, 136.53s). Outcome guards also authenticate the retained observation pair, original receipt digests and prerequisite claim; both integrity cases pass 139.87s and valid observation/retry passes 70.00s. | Original proposal/grant changes, unclaimed/legacy outcomes, disclosure action paths and authoritative effect reconciliation remain missing; committed-claim publication retry, lost local marker, concurrent retry and expired-parameter recovery now have component evidence. HTTP status, timeout and missing payload never prove an effect absent. `action` remains uncovered. |
| `child` | `WorkRequester.start/retry/advance` outgoing attempt identities and ambiguous acceptance; `DelegationTracker.reconcile/_save`; `GoalWorkStore`/`GoalWorkTracker` attempt/observation changes; provider `WorkStore.process` acceptance and task identity; `TaskCancellation.request/confirm/children_state/settle_pending`. | Requester `_guard/_send`; provider admission and task/continuation guards; parent/goal cancellation settlement; `task_stopped/task_settled` decisions. | First provider-owned policy-allowed and owner-approved acceptance now has a typed first-task plan, atomic task/decision/immutable relay and signed-publication guards at request/task/input/continuation/worker/owner reads. Six real initial/policy-withdrawal/publication/source-exit cases pass (669.39s); the final optimized warm/cold/policy trio passes in 284.48s and affected legacy/root compatibility passes six cases (362.35s). No child scope is complete. Root-side accepted/task-settlement observations remain separate. Existing local attempt identities and unknown-state rules remain in force. | Negative/withdrawn decisions, ambiguous sends, parent-child bindings and observed stopping/settlement still need owning capture and fresh-use qualification. Provider allocation claim is not provider acceptance. [Ticket 46](#ticket-46-child-producer-update) adds owning capture for these paths; see the [matrix](46-child-matrix.md) and [validation](46-validation.md). `child` remains uncovered. |
| `session` | `WorkerStore.prepare`, `replace_session`, `_revoke`, `finish`, `interrupted`, `return_pending`; worker generation/job identity and launch/stop observations; `ExecutionRecovery.checkpoint/reconcile_stopped/decision/continue_checkpoint` and continuation commit. | `WorkerStore.context/guard/action/run_prepared`; installed supervisor launch/reconcile; checkpoint compatibility and action-ledger guards; capacity release only from authenticated stable-job evidence. | First capability launch has a typed first-ID/task-CAS plan, atomic job/session/task/capacity relay and signed terminal before channel authority or execution. Context, continuation/delegation and peer/owner task reads verify publication; mandatory interruption stays independent. First actual execution/restart/replay green passes123.02s. Real handler revocation and live publication barrier pass; final repeated live barrier and both source-exit cases pass3/3 in434.04s, preserving original IDs/clocks and unknown held work without replay. Legacy worker/approved-provider compatibility passes3 cases312.07s; schema52 disk loss passes18.48s with fresh work disabled. Supervisor-bound replacement now has a typed exact-generation plan, atomic verifier/relay, signed terminal before new token return and full-history guards; initial installed green128.46s and six normal/chain/concurrent/barrier/source-exit cases pass770.88s. An unchanged rerun passes all three selected legacy/first-launch/source-loss compatibility cases (426.61s), followed by schema53 disk loss (21.61s). The earlier disclosure-preflight503 remains preserved with cause unverified; no fix is claimed. First capability finish now reserves the actual supervisor stop and exact original/latest-channel/task CAS before outcome SQL; stop evidence, session revoke, task outcome, one running/return release and immutable relay commit atomically. Signed terminal gates public completion and aggregate reuse. Genuine completed-worker/missing-stop red150.78s, first green157.25s; final corrected owner-command/live reuse barrier passes157.74s and normal/both-source-exit cases pass3/3 in446.50s. Source-loss publication preserves the original intent/IDs and does not run a worker or release again. Review's owner cancellation response P2 is reproduced131.17s and corrected after the safety command commits; exact retries use the same response guard. Affected legacy worker/pending-cancel/running-cancel compatibility passes3 cases320.12s, and schema54 disk loss passes21.79s with fresh work disabled. Checkpoint creation now independently reserves the original validated-state metadata and source CAS before atomic state/control/relay and one storage charge, with terminal-before-ack publication and saved-checkpoint reuse under the storage lock. Normal/concurrent/retry/restart pass2/2 in237.13s; first-plan lost-reply and actual custody-outage cases also pass. Both source-exit sides, live owner cancellation and originalsessionexpiry now pass across preserved runs. Retained-state cleanup remains pending. Restore's effective view locally revokes old sessions while preserving job state and holds. | Other worker roles/job generations, revocation, stop/outcome paths outside the first finish/return/reconciliation families and checkpoint continuation still need owning capture tied to the original stable job. [Ticket 47](#ticket-47-session-producer-update) adds owning capture for continued-job generations, decision jobs, mandatory interruption and checkpoint continuation; see the [matrix](47-session-matrix.md) and [validation](47-validation.md). Retention changes to saved checkpoints move to [ticket 61](issues/61-checkpoint-retention-capture.md). A revoked or expired session cannot prove its process stopped. `session` remains uncovered. |
| `delivery` | `DeliveryStore._receive` event/message deduplication, receipt and queue charge; `Coordinator.process_one`, `enqueue`, `dispatch_one` inbox/outbox claim, intent and observed delivery; requester/disclosure delivery-specific claims and acknowledged outcomes. | Inbox processing; coordinator claim/send/retry; exact receipt/dedup checks; requester `_send` and disclosure dispatch with current policy, identity, membership and content authority. | No independently captured delivery family; captured coordinator generation alone does not cover inbox/outbox mutations. | Pre-loss accepted receipts, pending/ambiguous sends, spent delivery identities and queue/publisher charges need owning capture. [Ticket 48](#ticket-48-delivery-producer-update) adds owning capture for inbox receipts, processing, event ingest and expiry, outbox enqueue, claim and send; see the [matrix](48-delivery-matrix.md) the validation record `48-validation.md` (to be written), the [code review](reviews/48-code-review.md), the [Standards/Spec review](reviews/48-standards-spec-review.md) and [issue 62](issues/62-capture-relay-storage-reclaim.md) (relay storage reclaim). Missing receipt is not non-delivery. `delivery` remains uncovered. |

The table is a maintenance inventory, not authority to serialize generic SQL
after-images. Each added boundary still needs its own closed safe schema, bounded
resources, exact policy/identity bindings and behavioural evidence. Raw payloads,
configuration bodies, credentials and arbitrary explanations do not enter journals.

## Dependency closure before fresh work

- **Content use/copy:** complete deletion history and source bounds for every
  ancestor, current consent/original-owner permission, current revocation and
  membership, applicable action/approval consumption and delivery state. Missing
  payload stays missing; a configuration backup grants no new copy permission.
- **Request/child dispatch:** current goal and planning revisions, cumulative
  allowance, allocation claim/continuation, child/request identity, action and
  delivery spent state, fencing and current identity/membership. The recipient's
  durable acceptance remains a separate fact.
- **Worker launch/continuation:** complete task/acceptance and input lineage,
  current allocation/capacity, worker/session generations, exact installed
  supervisor evidence, children and all prior external effects. Unknown stopping
  or effects retain reservations, claims and tombstones.
- **Release/renewal/reuse:** preserve cumulative usage and spent IDs; require the
  owning observed settlement or explicit permitted renewal. No journal timeout,
  source loss or absence in the restored snapshot authorizes a release.

The current conservative result is whole-authority quarantine for missing scope
coverage. Per-entity relaxation would require a separately explicit, validated
dependency closure; this inventory does not implement that relaxation. Even a
complete current journal is evidence rather than a replacement for live identity,
membership, original-owner and supervisor/effect reconciliation.

## Historical component sequence — no further ticket31 capture work

The first unchanged root-claim observation/negative-reconciliation slice now has
real Linux crash, custody outage, restart, owner-as-peer denial and absent-provider
preservation evidence. First live open/uncancelled accepted-task observation also passes its real
HTTPS/provider tracer and source-loss/restart/cancellation characterization. It
retains the task identity and full hold. The typed root-side lifecycle slice now
links each monotonic continuation/settlement transition to the exact accepted
parent and actual source CAS. Unknown stopping/effects retain holds; signatures
and task revision/core consistency precede reuse. Its expanded installed
fault/integrity/effect/withdrawal/disk-loss cohort passes five cases (609.24s). The first provider-owned policy-allowed acceptance slice now passes six real
normal/policy-withdrawal/publication/source-exit cases (669.39s). Combined approval acceptance now has typed action+child custody and atomic grant/task evidence. Its four installed normal/revocation/source-exit/actual-expiry/replay cases pass406.13s and three affected legacy/root compatibility cases pass298.45s. Schema51 disk loss passes15.48s with original uncertainty and fresh-work denial preserved. Provider lifecycle/sessions, authoritative
effect capture, inherited allocations and complete accounting remain missing.

The protected broker's first policy-allowed claim now has destination-boundary
and corrected concurrent-enrollment evidence. Postcommit custody outage and lost-marker/concurrent/expired-parameter publication
recovery also pass. Approval-based claim/consumption capture passes its first
actual destination-boundary case. Concurrent exact publication retries after real
postcommit custody loss and real revoke/expiry between intent and claim also pass.
First captured claimed-action outcome observations now have an actual missing-record
red, initial green and real daemon-loss/source-exit concurrent publication evidence.
The final-lock enrollment recheck is corrected and all four affected cases pass
(373.89s).
Unclaimed outcomes, broader action lifecycle and authoritative business-effect
reconciliation remain separate missing paths.
An HTTP response still never proves a business effect. Unknown claims are not
repeated, and no action coverage is asserted.

Missing owning transitions are assigned to41–48; qualified epoch/baseline linkage,
complete latest-state replay and live reconciliation to49; positive restored work
to50. Ticket31 retains only final conservative-boundary validation, review and PR.
Historical paragraphs below preserve prior component results and limitations;
their old “remaining ticket31” wording is superseded by this routing map.


## Bounded worker return-to-pending capture (schema55)

The installed supervisor return seam now has a distinct typed plan/capsule bound
to the original accepted request/deadline, launch and latest committed session.
Its independent intent shares the stable final-stop transaction with finish;
a competing session replacement or different finish cannot consume it. Original
source/request facts repeat under the owning CAS. Stop evidence, channel revoke,
task advancement, one running/return release, conditional pending reservation and
immutable relay commit atomically. An already elapsed original bound creates no
pending place. Signed publication precedes acknowledgement, public task reads
and aggregate capacity reuse. Source loss can retry only historical publication,
without code replay or business output retention.

This is a subset of accounting/child/session, not complete scope coverage. Owner
cancellation racing after intent invalidates the source CAS and retains unknown
execution/unconfirmed cancellation plus the full running/return holds. No new
accepted deadline or permission is granted. Other stopping/revocation roles and
checkpoint continuation still need owning capture. Every scope remains uncovered;
coverageScopes is empty, baselineHash/stateRoot are absent and restored fresh work
stays disabled. Exact component results and limitations are recorded in
`evidence/31/qualification.json` and `reviews/31-worker-return.md`.


Schema55 component qualification now includes all seven return cases on the final
runtime across preserved runs (normal in the initial partial cohort, expiry and
conflicting-use2/2 in281.55s, four fault cases4/4 in486.73s). Three selected
finish/trusted-stop checkpoint/scheduling compatibility cases pass350.17s, then
schema55 disk loss passes15.55s (control RPO1.523419s/read-only RTO9.070732s;
fresh work disabled). Earlier invalid-bound/short-admission/daemon-fixture failures
and the failed nonqualification diagnostic are preserved separately. Native239
passes/588 explicit skips and static checks pass. Both review axes report zero
remaining actionable findings for this bounded slice. Broader capture, baseline
and live reconciled restored work remain pending.


## Bounded trusted interrupted-job stopping (schema56)

Installed reconcile_stopped now binds actual stopping to the original lost job,
revoked latest channel, accepted request/deadline and exact source snapshot. It
preserves the first revocation time; the active-session parent digest describes
historical identity, not revived authority. Independent reservation precedes SQL;
current fencing/source checks repeat before atomic stop, capacity transfer,
conservative recovery decision and immutable relay. Terminal publication gates
acknowledgement/reuse. Exact retries do not repeat mutation or execute code.

The lost-reservation-reply P2 is genuinely reproduced and corrected by returning
the authentic first plan and receipt. Current source/request/outcome facts must
still match; first observation IDs/time/observer remain historical. Actual reds,
initial green and corrected lost-reply green are preserved. All seven Linux
fault/restart/expiry cases pass819.62s; three selected affected compatibility
cases pass355.30s, followed by schema56 disk loss14.99s (control RPO1.381711s/
read-only RTO8.803763s; fresh work disabled).
No broader scope is declared covered. Mandatory interruption/revocation capture,
checkpoint continuation and broader state retention, baseline/latest replay and positive live restored
work remain missing. See `reviews/31-worker-reconciliation.md` and
`evidence/31/qualification.json`.


## Bounded checkpoint creation (schema57)

Checkpoint creation now retains a typed original plan before saving state, with
atomic state/control/immutable relay and an exact one-time storage charge. The
plan pins launch/session, handler/validator, input/action ledger, current policy
and original bounds. Signed terminal publication precedes acknowledgement;
custody contains only metadata and hashes. The genuine acknowledgement-time RED
(109.56s) is preserved, as is the later two-reservation duplicate-insert RED
(111.13s). A saved-checkpoint recheck under the storage lock fixes the latter.
Normal/concurrent/retry/restart cases pass2/2 in237.13s on source `2c341da`;
schema57 disk loss passes14.79s with fresh work disabled. Both source review axes
and the final concurrent oracle report no remaining actionable findings.

Further qualification now verifies the same first plan/intent/clocks after a
lost reservation reply (118.40s), and real custody loss after checkpoint SQL
(126.04s). Historical publication after source loss must preserve unknown
execution and the full running/return holds; saved state is not stopping
evidence. Before-terminal source exit passes in a partial cohort; after-terminal
passes122.29s after bounded terminal log draining and an explicit public recovery
observation wait. The initial missing-marker and premature-read failures remain
separately preserved. The stronger live cancellation/originalexpiry pair now passes238.22s with an
independent publicaccepteddeadline pin before launch. Full native239 passes/603
explicit skips and static409 checks pass. Retained-state expiry/cleanup, affected
compatibility, captured continuation, complete source
coverage/baseline/latest replay and positive live restored work remain pending.
See `reviews/31-worker-checkpoint.md` and `workerCheckpointCapture` in the evidence
manifest. These creation records grant no whole-scope coverage.


## Joined baseline and suffix inputs

`restore_replay.read_recovery_snapshot` now ties the registered baseline cut and
the baseline-fetch checkpoint to a later fully verified journal. It preserves
full history, the post-baseline suffix and both pending-intent sets. The actual
source SQL/terminal boundary crosses the baseline in the installed tracer; an
unrelated unknown intent survives. This supplies authenticated inputs for state
projection. It grants no owning-scope coverage and does not materialize latest
quarantine state or authorize work. Full capture/activation, projection and live
reconciliation remain pending.


## Passive quarantine projection

The operator projection SDK now persists the safe baseline and accepted journal
provenance separately from immutable archive records. It replays coordinator
fences, recognizes the exact source SQL already present before a delayed terminal,
and applies shared local session/lease denial without changing job state or
releasing holds. Other terminal types remain independently retained and are
counted as deferred. Projection rows/root/provenance are one SQL publication;
root-bound reader pages use one statement snapshot. This is partial state
projection, not complete source coverage or permission to resume work. Complete
typed replay, qualified activation and live reconciliation remain pending.


Identity-denial projection now merges signed `(issuer,kind,reference)` keys
without duplicates or removal. An exact baseline row retains its known SQL
clock when its terminal follows capture; a newly reconstructed denial has an
explicitly unknown clock. The installed tracer also qualifies different-root
replacement failure/retry after an actual later source revocation. Output has
independent100,000-row/128MiB/1MiB-frame limits. Other typed replay, concurrent
publication, complete capture/activation and live reconciliation remain pending;
no owning scope becomes covered from this addition.


Retained-content replay now handles matching existing baseline ledgers:
collection clocks/digests stay fixed, independently covered original floors can
only shorten deadlines, and flat-ancestor bounds propagate. Removal proof rows
require a matching committed obligation and observed completion. Payload absence
never creates proof or refunds restored storage. Missing post-baseline collection
ledgers and unknown original revisions remain deferred; conflicts/missing required
ancestry reject projection. Other typed replay, all owning capture/epoch coverage
and live safe activation remain pending. No capture scope is declared covered.

## Post-baseline inline control reconstruction

The passive projector now reconstructs confirmed inline original/derived first
creations whose independently retained intent follows the registered baseline
cut. It checks the baseline owner, rejects duplicate/colliding first plans and
adds historical origin/retention controls through the existing bounded emitter.
First effective deadlines and immutable digests/clocks/flat ancestry survive;
existing restrictive history still applies. An old intent with a later terminal
cannot recreate a missing pre-baseline row. Unterminated plans create no rows.
The real source-volume-loss tracer passes85.293s with two new confirmed items
and one post-SQL/pre-terminal uncertain item. Earlier fixture-filter and genuine
missing-replay failures remain preserved in qualification.json's
postBaselineInlineReplay. A subsequent local-variable-only rename fixes strict
mypy without changing runtime behavior. File controls, eligible derived-own
original-family floors, later consent and complete accounting remain missing.
All scope coverage and fresh authority remain denied. Final integrated runtime
validation and whole-ticket review remain pending.

## Network membership projection

Passive membership replay now authenticates exact baseline before/after DTOs
against committed network membership capsules and contiguous revision/state/clock
links. It validates redundant identity/record fields, preserves source control
byte accounting and accepts an already-in-baseline SQL/delayed-terminal change
once. Confirmed later revisions can replace that historical view; pending
removal supplies no inferred outcome. Missing enrollment rows remain deferred.
The installed real network disk-loss tracer and affected agent recovery tracer
pass2/2 in143.681s on image982a887b. A genuine missing-replay red31.886s, two
network backup fixture setup denials and a reader-only inspection fixture error
remain preserved. The test uses actual NetworkBackupSource with separate narrow
identity/profile and zero configuration copies; it fabricates no token or copy
grant and makes no live OIDC claim. Ruff/format/strict mypy419/imports/frozen lock
pass. Command/events, local membership conflict/blocked observations, enrollment
capture, other typed state, qualified epochs/complete owning coverage and positive
live restored work remain missing. No scope is covered or authority enabled.
See membershipProjection in qualification.json; final integrated qualification
and whole-ticket review remain pending.

## Reconstructible root issuance facts

New root issuance now uses a distinct recoverable plan/capsule subtype retaining
its exact closed AllocationBinding and the frozen control catalogue's named
numeric limits. Descriptive limits/configuration bodies are omitted; contract
identities obey2048-byte UTF-8/NUL limits. Source SQL repeats binding/numeric-limit
checks alongside existing revision/hash CAS. The new variant writes first
issuedAt as the actual goal.updatedAt logical transition value; no commit-time
observation is claimed. Legacy shape and first-plan retry remain unchanged.

The real source SDK/HTTPS membership/custody cohort passes2/2 in183.712s,
including invalid-name no-charge/no-intent checks and genuine old-source
issuance/current-source retry preserving signed history. The old source is rebuilt
from committed36dc19d src under a dedicated tag after the first legacy attempt
finds its selected image absent. The final imagef89ed232 also passes the existing
source-kill-before-SQL-COMMIT test1/1 in92.687s, preserving its first plan and
one eventual unit through rollback/retry. Missing-facts red84.994s, initial
one-pass/one-missing-image failure158.274s and the existing80% disk setup
failure54.572s are retained. Six exact old unused/unshared immutable pip cache
entries are removed, with image/container/volume inventories unchanged; root79%
to76%. Static419/imports/frozen lock pass and both focused review axes are clear.

This supplies replay inputs, not completed allocation projection or scope
coverage. Legacy records gain no invented facts. Claim/closure/observation/task
replay, other owning source coverage/qualified epochs, live dependency
reconciliation, proven-safe restored work and final integrated qualification/PR
remain pending. See recoverableAllocationCapture in qualification.json and
reviews/31-reconstructible-allocation.md.

## Confirmed root allocation projection and unresolved intents

Recoverable root issuances now reconstruct safe allocation rows and cumulative
goal charges through exact retained source hash/revision chains. Baseline SQL
with a delayed terminal applies once. Confirmed expiry closures and negative
provider observations retain their original clocks and can close reservations;
unchanged-limit claims reuse the pinned numeric controls. Changed-limit claims,
legacy missing facts and unjoinable histories refuse replacement before target
SQL, preserving the previous root, known charges and holds. Accepted-head status
exposes the older projection. The task-settlement reducer branch is inspected,
but not runtime-qualified by this cohort.

Reader-only uncertainty inspection exposes original signed pending intents with
unknown source outcome, bounded accepted-head pagination and one SQL snapshot.
Missing projected rows supply no proof of rollback or nonexecution. Real failed
target COMMIT, source DB fencing, custody restart, stable replay and offline
inspection pass, alongside the changed-limit preservation regression and the
existing actual source-volume-loss baseline compatibility tracer:3/3 in352.655s
on imagecdd53860. The new accounting cases fence source connections rather than
destroying volumes. Trusted SDK compatibility identities and actual HTTPS/OIDC
membership remain the agreed seam; no new inbound authentication qualification.

Initial timestamp/setup and expiry-trigger fixture failures, genuine missing
projection red88.060s and accounting-regression red114.999s are retained in
allocationProjection in qualification.json. Static422/imports/frozen lock and
documentary contract checks pass; both focused review axes are clear. Storage
usage remains a baseline held minimum. All8 scopes remain missing and fresh work
disabled. Other typed replay, complete capture/epochs, current dependency/effect
reconciliation and final integrated qualification/review/PR remain pending.

## Recoverable changed-limit claim controls

New root claim plans retain exactly the frozen named numeric controls, excluding
descriptive profile metadata. Source SQL repeats them under its full-profile hash
and revision CAS. Typed unions preserve new and legacy signed shapes; retry keeps
the first variant and clock. Confirmed new controls replay into passive rows.
Legacy missing facts still refuse replacement without resetting charges or holds.

On image78cec49c, ordinary and actual old-image/current-source cases pass in the
three-case418.356s run. The interrupted new claim reaches a fixture rollback
comparison error after successful first-plan retry; correcting the expected last
publication makes that case pass separately in158.376s on the same image. Actual
source exit after SQL before terminal, custody restart, pinned clocks/usage,
numeric source oracle, target COMMIT rollback and offline pending-intent inspection
are exercised. Source DB fencing is distinct from volume destruction. Genuine
missing-behavior red127.291s and disk-pressure80 setup error56.696s are retained.
Five exact old unused/unshared immutable build-cache entries are removed with
images/containers/volumes unchanged (78%->76%). Static422/imports/frozen lock pass;
both component review axes are clear. See recoverableClaimReplay in
qualification.json. All scopes remain uncovered; full-ticket dependencies above
still apply.

## Confirmed file controls and completed file-parent lineage

Confirmed post-baseline file plans/completions now add origin, retention and
artifact DTOs. Signed size/digest/binding and historical availability preserve
the full byte hold. Unretained local locator, staging deadline and current
artifact SQL deadline stay null under the frozen nullable DTO. Baseline-known
controls survive a delayed terminal unchanged; unterminated files create no
confirmed rows and remain inspectable signed uncertainty. Aggregate storage and
stream/later artifact lifecycle reconciliation remain incomplete.

Captured inline derivation can now use a completed original file parent. Source
uses authenticated description/current lifetime rather than inline bytes, while
custody and restore join the earlier file transaction to the same producer,
owner/classification and immutable first facts. Original-inline floors do not
certify file-family floors; descendants retain known ancestor ceilings.

The final installed cohort passes3/3 in195.542s on imagec947aa09: actual private
file-volume and verified PostgreSQL-volume loss with offline reader inspection,
old inline-derived precommit rollback/retry and broad baseline compatibility.
Initial operator/source resume setup failure19.835s, genuine missing file-parent
enrollment red31.321s and candidate inline-byte API denial28.968s remain separate.
Strict mypy/Ruff/format423, imports and frozen lock111 pass. Both fresh review axes
and focused metadata-source follow-ups have zero actionable findings. See
fileControlProjection in qualification.json and reviews/31-file-replay.md.
All scopes remain uncovered; complete owning capture/epochs, broader typed state,
latest accounting, live reconciliation/safe restored work and final integrated
qualification/review/PR remain pending.


## Broker claim, approval consumption and receipt projection

Confirmed broker claims now reconstruct spent controls without original action
bodies. Baseline-known claim clocks survive and omitted source clocks stay null.
Granted baseline approvals validate exact before/after hashes; already consumed
baseline approvals anchor the signed after hash. A baseline pending grant or an
absent proposal yields partial consumed controls: known binding/creation metadata
survives, while omitted grantor/original expiry stays null. No effective approval
ceiling substitutes for the stored original expiry. Full-prefix uniqueness and
exact receipt claim/producer/order links precede target SQL. HTTP success remains
effect-unknown and uncertain, with no automatic resend or restored payload.

The genuine missing-claim red takes121.456s; the first full
tracer passes in184.166s. The final expanded action/approval,
file-loss and baseline compatibility cohort passes3/3 in315.750s
on imagedec41c98. It exercises actual owner service-client grants, broker/
membership/destination HTTPS, source exits, all baseline approval variants, new
actions, target rollback, custody restart and offline readers. Four real source
effects stay four throughout recovery. New action source DB connections are
fenced, not destroyed; the two compatibility tracers include actual source-volume
loss. Approval300s is explicitly activated before grant without renewing clocks.

Static425/imports/frozen lock111 pass; fresh Standards/Spec each report0 actionable
findings. Six exact old immutable unshared pip build caches are pruned after
preflight (79%->76%), image IDs unchanged; no container/volume removal commands.
Non-null private result-hash replay is source-inspected only here. Latest owning
approval/action capture, external-effect reconciliation, broader typed state,
complete ledgers/epochs/live safe work and final integrated qualification/review/PR
remain pending. See actionControlProjection in qualification.json and
reviews/31-action-replay.md. All eight capture scopes remain uncovered and fresh work remains disabled.


## Checkpoint metadata and byte-hold projection

Confirmed checkpoint creations now reconstruct exact safe SDK metadata and scalar
bindings. Already-observed baseline SQL preserves its consumption and stricter
or unknown retention bound without a second charge. Only first intents after
the baseline cut can create omitted controls. New byte holds preserve the maximum
of baseline plus unique new charges and source aggregate observations for those
new checkpoints. No lost-payload refund, usable state, stopped-worker inference,
capacity release or continuation authority is supplied.

The genuine missing-checkpoint red takes147.996s. First before-creation restore
passes in the333.722s two-case cohort; its delayed-terminal case exposes an
assertion comparing equivalent UTC Z/+00:00 strings. The corrected delayed-
terminal case and existing broad source-volume-loss compatibility pass2/2 in
272.141s on image476aecf7. No production change follows the initial image build.
Initial requested-deadline admission failure95.722s is retained separately.
New checkpoint cases fence source DB connections and remove local baseline;
actual volume destruction belongs to the separate compatibility case.

Ruff/format/strict mypy427, imports, frozen lock111 and documentary contracts
pass; frozen catalogue compatibility passes1/1 in1.991s. Both component reviewers
find no actionable code defect; optional fixture naming is corrected. Multiple
checkpoints, consumed/null/shorter baseline variants and hash/scalar/pre-cut
omission denial branches remain source-reviewed rather than directly runtime-
qualified here. See checkpointControlProjection in qualification.json and
reviews/31-checkpoint-replay.md. Worker launch remains deferred. All8 capture
scopes, complete latest accounting/live safe work and final integrated native/
Linux qualification, whole-ticket review and PR remain incomplete.


## Finished recoverable first-launch slice at scope redirect

The pending first-launch slice completed its four selected Linux cases and both
review axes before closeout: worker/task/request/capacity replay, both checkpoint
cuts with combined storage holds, and actual post-SQL/pre-terminal launch exit
and restart pass4/4 in644.623s on image5e362773. The exact safe before-task facts
repeat under source CAS, distinct delivery/input digests remain separate, and
atomic capacity revisions order replay. Sessions stay revoked and unknown
running/return reservations remain held. Shared storage sums unique charges
before aggregate floors. No source-volume-loss claim is made for this cohort.

All source-model, fixture and availability failures remain recorded separately
in workerLaunchProjection in qualification.json. Bounded six-ID immutable unused
build-cache cleanup reduces78%->75%, images unchanged; the unchanged image passes.
Source pressure telemetry for the preceding availability failure was not retained,
so its exact cause remains unproven. Static432/imports/frozen111/contracts and
frozen catalogue checks pass. Both reviews0 actionable. No unfinished capture
slice is being carried into the conservative-closeout scope; unqualified legacy,
delayed-launch, multi-launch and denial variants are explicit follow-up coverage.
No scope coverage or fresh authority is granted.

Ticket 41 D9 now captures configuration-body first bounds, signed publication, and private backup export guards.
Both independent reviewers confirm the final correction through `0e0da0b`.
Eight installed component cases cover corrected D9 cohorts.
D10–D13 and D16 remain unfinished. This progress grants no complete scope, epoch, restored-work, or release qualification.

## Ticket 41 finite producer completion, 2026-11-20

The [approved D1–D16 matrix](41-deletion-matrix.md) is implemented and independently reviewed.
`FirstBoundCapture` binds the closed owner catalogue before fresh private use.
`RecordRemovalCapture` and fixed SQL cleanup triggers bind actual local removal without cleanup RPCs or new source quota.
The separate event operator publishes its own event-schema removal.
Captured task-input parts and broker results retain exact first proofs inside their fixed owner removal.
[Final evidence](evidence/41/record-removal.md) maps every primary kind and preserves all failed diagnostics.
The frozen ticket31 inventory remains historical.
This component grants no complete deletion scope, qualified epoch, latest-state replay, restored work, workload, or release gate.

## Ticket 42 producer inventory, 2026-11-21

[Ticket 42](issues/42-recovery-revocation-capture.md) supplements the frozen
revocation row. Agent membership events, conflict floors, live observations
and outage holds now use the agent runtime revocation producer. Singleton
policy and limits changes retain exact activation revisions and digests.
The operator producer keeps its existing intent-before-denial rule.

[Transition matrix](42-revocation-matrix.md) records the owning paths and use
guards. [Validation](42-validation.md) records the executed checks and limits.
Ticket 49 still owns baseline linkage and live reconciliation.
Ticket 50 still owns fresh work after restore.

## Ticket 43 producer inventory, 2026-11-21

[Ticket 43](issues/43-recovery-fencing-capture.md) supplements the frozen
fencing row. The [v1 contract](43-fencing-matrix.md) identifies each transition.
The coordinator keeps the exact intent, generation and deadlines until
publication. Renewal and expiry enforce the live lease. Worker, broker and
delivery guards use the published generation.

The protected registry retains distinct signed revision proofs. It reserves
proof and stream capacity before it advances the floor.
The installed source pin and the existing operator connection fence supply the
producer boundaries for ticket 49.
[Validation](43-validation.md) links each boundary to installed evidence.
Restore quarantine stays in effect.

## Ticket 44 accounting producer update

[Ticket 44](issues/44-recovery-accounting-capture.md) supplements the frozen
accounting row. Its [matrix](44-accounting-matrix.md) links inherited allocation,
goal, plan, capacity and quota owners to installed checks.
The [validation record](44-validation.md) identifies the exact tested sources.

The new source captures additional transitions and verifies signed slot releases
before reuse. Stable quota owners preserve exact retries. Mandatory cleanup
stages metadata charges and retains confirmed refunds for separate publication.
See the [independent reviews](reviews/44-code-review.md). The `accounting` scope
stays uncovered for restore enablement.

## Ticket 45 action producer update

[Ticket 45](issues/45-recovery-action-capture.md) supplements the frozen action
row. The [action matrix](45-action-matrix.md) links approvals, broker proposals
and observations, disclosure claims, and grant consumption to their owners.
The original disclosure authority checks local policy and consent before it
loads private decision history. It can close the exact decision during outage.
The [validation record](45-validation.md) records the installed evidence.

The installed reconciliation boundary retains authoritative evidence for the
original spent claim. HTTP results retain their transport classification.
The signed prefix keeps unresolved evidence. Tickets 49 and 50 own scope
qualification and fresh work.

## Ticket 46 child producer update

[Ticket 46](issues/46-recovery-child-capture.md) supplements the frozen `child`
row. Its [matrix](46-child-matrix.md) lists the requester, provider, goal-work,
delegation and cancellation owners. The [validation record](46-validation.md)
records the installed cases and the exact tested sources.

The new source captures attempt identities, retries, preparation, parent-child
bindings and dispatch claims. It also captures provider and root decisions,
stop intent, observed children and cancellation settlement. Each change has an
independent intent, an atomic relay and a terminal before acknowledgement or
fresh use. Mandatory restrictions commit with a gap during custody outage and
stay denied. See the [independent review](reviews/46-code-review.md).

The `child` scope stays uncovered. Ticket 49 qualifies linkage and ticket 50
owns re-enablement.

## Ticket 47 session producer update

[Ticket 47](issues/47-recovery-session-capture.md) supplements the frozen
`session` row. Its [matrix](47-session-matrix.md) lists the continued-job
generations (W1–W6), decision jobs (D1–D5), mandatory interruption and stop
guards (I1–I6) and checkpoint continuation and retained-checkpoint lifecycle
(K1–K5). The [validation record](47-validation.md) records the installed cases,
a row-by-proof table and the exact tested sources.

Captured checkpoint continuation (K1) replaces the earlier explicit denial.
Each job has one captured root. Each change has an independent intent, an
atomic relay and a terminal before acknowledgement or fresh use. Mandatory
interruption and lost decision closes commit with a gap during custody outage
and stay denied. A runtime without a captured coordinator lease does not sweep
(decision 50). See the [code review](reviews/47-code-review.md) and the
[Standards/Spec review](reviews/47-standards-spec-review.md).

The `session` scope stays uncovered. Ticket 49 qualifies linkage and ticket 50
owns re-enablement.

## Ticket 48 delivery producer update

[Ticket 48](issues/48-recovery-delivery-capture.md) supplements the frozen
`delivery` row. Its [matrix](48-delivery-matrix.md) lists inbox receipts and
deduplication (V1–V5), inbox processing, event ingest and expiry (P1–P4), the
coordinator outbox, claim and send (D1–D5), requester and disclosure delivery
outcomes (Q1–Q5) and pre-loss receipts, adoption and spent identities
(X1–X5). The validation record `48-validation.md` (to be written) will record the
installed cases, a row-by-proof table and the exact tested sources.

Each change has an independent intent, an atomic relay and a terminal before
acknowledgement or dependent fresh use, including a deduplicated return, a
woken goal evaluation and the reuse of a released queue slot. A requester stop
receipt and an expired event commit with a sticky gap during custody outage and
stay denied; an expired event's inbox slot stays held until ticket 49. Legacy
rows are adopted by a bounded sweep and denied until then. A missing receipt
never proves non-delivery, and a claimed but unsent request is never resent
(decision 18). See the [code review](reviews/48-code-review.md) and the
[Standards/Spec review](reviews/48-standards-spec-review.md). Relay storage
is permanent and shared by every principal; [issue 62](issues/62-capture-relay-storage-reclaim.md)
owns reclaim and must be resolved before tickets 37, 38 and 39 can pass
(decision 43).

The `delivery` scope stays uncovered. Ticket 49 qualifies linkage and ticket 50
owns re-enablement.
