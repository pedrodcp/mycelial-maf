# 31: Conservative control restore and quarantine

Status: conservative restore14/14 passed; broader initial regression failures and separate serial diagnostics recorded; draft PR33 open.
PR: [33](https://github.com/pedrodcp/mycelial-maf/pull/33).
Updated: 2026-11-17.

## Active scope — user redirect2026-11-17

Ticket31 ends at safe, isolated read-only/quarantined restore. Authenticate the
archive against independent signer registration, retain only bounded safe control
DTOs, apply available independently current restrictive evidence and revoke old
sessions/coordinator claims. Keep incomplete scopes quarantined with fresh work
denied. Missing records/payloads never establish non-execution, free capacity,
stopped workers, unused approvals or absent external effects; retain holds and
tombstones. Run actual source-disk loss and report control RPO/read-only RTO
against the separate one-hour gates.

Retain finished capture/projection slices and their guards as partial evidence;
none grants whole-scope coverage. At the redirect, the last worker slice was retained because
both reviews and its4/4 Linux run completed; no new capture family or migration
is started for closeout. No other unfinished production slice is carried.

Full deletion/revocation/fencing/accounting/action/child/session/delivery capture
is deferred respectively to [41](issues/41-recovery-deletion-capture.md),
[42](issues/42-recovery-revocation-capture.md), [43](issues/43-recovery-fencing-capture.md),
[44](issues/44-recovery-accounting-capture.md), [45](issues/45-recovery-action-capture.md),
[46](issues/46-recovery-child-capture.md), [47](issues/47-recovery-session-capture.md),
and [48](issues/48-recovery-delivery-capture.md). Qualified fenced baseline/epoch
activation/abort/rollover, complete latest-state replay and authenticated live
identity/membership/owner/supervisor/allocation/child/effect reconciliation belong
to [49](issues/49-recovery-epoch-linkage-and-reconciliation.md). Positive proven-safe
fresh work belongs only to [50](issues/50-proven-safe-restore-reenablement.md).
Existing basic fenced baseline capture/retrieval and validated passive replay stay.

Feature status and the partial A55/A77/A82 mapping are authoritative in
[ticket31](issues/31-quarantined-control-restore.md). Available evidence application
is partially met through conservative denial wherever history/completeness is
missing; positive reconciliation is deferred, not claimed satisfied by denial.
No acceptance ID or later release/workload/isolation gate is declared passed.

## Conservative acceptance status

| Criterion | Status | Evidence or deferred owner |
| --- | --- | --- |
| Isolated passive restore with ordinary mutation, dispatch and egress disabled | Met | Quarantine and disk-loss suites; protected inspection never supplies business authority. |
| Independently registered signer; tampered, wrong-signer, expired and incompatible archives rejected | Met | Quarantine rejection matrix and closed versioned control catalogue. |
| Restored authority expires; old sessions and coordinator claims cannot authorize use | Met | Quarantine/current-denial tests; old job identity and unknown holds survive. |
| Current restrictive revocation, deletion and fencing evidence applies | Partially met through conservative denial | Available authenticated families apply; incomplete histories keep scopes quarantined. Complete producers41–48 and integrated current-state closure49 remain deferred. |
| Missing records never prove non-execution; unknown effects retain reservations and tombstones | Met by exercised conservative denial | Passive restore/rollback/pending-intent/disk-loss tests; no scope coverage, capacity refund or fresh-work authority inferred. |
| Retain finished capture slices as partial evidence without scope coverage | Partially met: retained with historical component evidence; current broad regression failures unresolved | Capture behavior is not proved by denial. Conservative restore14/14 passes separately; all eight scopes remain uncovered and guards stay enabled. |
| Actual disk loss and separate one-hour control RPO/read-only RTO gates | Met | Final-image disk-loss drill: control RPO2.987445s, read-only RTO13.594212s; no full-work or reference-host qualification. |
| Complete scope capture, qualified fenced baseline/epoch linkage, latest replay and live reconciliation | Deferred |41–48 own producer matrices;49 integrates baseline/epoch/latest/live closure. Existing basic baseline/passive projections remain partial evidence. |
| Positive proven-safe fresh work after restore | Deferred |50, blocked by31 and41–49. Restore stays passive/quarantined. |

These statuses describe the conservative slice. The final regression reports,
including failures and skipped checks, remain authoritative for validation;
denial does not turn an unrelated failing feature test into a pass. The
[ticket acceptance mapping](issues/31-quarantined-control-restore.md#verification-scope)
names only the covered slices of A55, A77 and A82.

## Retained implementation design and deferred protocol detail

The material below preserves the implemented design and original protocol detail
for traceability. Statements about subsequent capture, completeness or positive
recovery are follow-up requirements41–50, not ticket31 exit criteria. The active
contract above supersedes the former open-ended slice sequence.

## First vertical slice

Add a protected local operator SDK/CLI operation, provisionally
`mycelial backup restore --quarantine --config PATH --backup-id UUID`, followed by
bounded restore-status/control inspection. The operator supplies a fresh isolated
target database, protected decryption identity and independently retained trust
configuration; the archive supplies none of these choices.

1. Authenticate the detached manifest against the existing external backup signer
   registry; verify ciphertext digest, authority, absolute expiry and a supported
   schema/table-set version. Stream decryption with the inspected executable held
   open by descriptor. Never stage an unprotected plaintext archive.
2. Parse only a closed versioned control DTO catalogue, with bounded records and
   no archive-selected SQL, code, credentials, paths or endpoint registration.
   Validate decrypted authority/schema/table-set against the signed manifest.
   Unsupported fields, duplicates, inconsistent counts/digests and trailing data
   reject the import transaction.
3. Import safe control identities/accounting into isolated quarantine storage.
   Excluded payloads remain absent. Configuration-body frames remain unavailable
   until current deletion/retention and original-authority checks succeed; archive
   inclusion alone grants no rehydration or additional-recipient permission.
4. Make restored worker sessions and coordinator claims unusable locally. Preserve
   old job/action identities, usage, capacities and unknown external effects.
   Revoking a restored credential does not prove its old process stopped.
5. Start only an explicit quarantine/read-only profile or entry point: no worker,
   coordinator, planner, delivery transport, peer client, ordinary maintenance or
   other mutation loop. Do not start the normal server with a nominal flag while
   retaining its background writers. Readiness remains false; protected operator
   control inspection can be available without enabling business authority.
6. Produce a bounded report identifying missing payloads, evidence coverage and
   quarantined families. Missing journals/checkpoints do not prevent safe staging
   and inspection; they prevent affected authority from becoming usable.

First real tracer: create a real encrypted backup containing known control and
excluded private data, restore to a new isolated fixture DB, inspect its safe
control records through SDK/CLI, and deny mutations/dispatch/private reads. Add
signature, wrong-authority, expiry, schema, interrupted-import and restart cases.
Record measured control RPO and read-only recovery time during the later disk-loss
tracer; do not invent a deadline for reconciling unavailable external actors.

`backup_crypto.inspect_backup` currently combines ciphertext authentication with
live configuration-deadline checks. Preserve that public verification/new-copy
behaviour. Restore needs a separate internal authentication result that cannot be
mistaken for permission to use configuration content when the original DB is lost.
Do not misuse its rotation-only expired inspection option to bypass restore gates.

## Ownership seams to instrument subsequently

| Owning code | Recovery-relevant transition | Evidence that must survive loss |
| --- | --- | --- |
| `operator.py`, `store.py`, `network.py` | identity revocation, membership change, protected operator fencing | Exact public identity reference, authority epoch, revision and effective denial; no credentials. |
| `coordinator.py` | coordinator generation; inbox/outbox claims and recorded delivery | Stable intent/receipt/hash, generation, claim and uncertain/observed outcome. |
| `goals.py`, `allocations.py` | cumulative issuance/consumption, allocation claim/closure | Goal/allocation/unit IDs, binding hashes, monotonically spent counts, continuation state. |
| `approvals.py`, `broker.py` | approval consumption and irreversible broker dispatch claim | Exact approval/action/claim IDs, policy epoch and binding digest, immutable spent/uncertain state. |
| `work.py`, `workers.py`, `recovery.py` | acceptance, worker session/generation, capacity reservation and observed stop | Stable task/job/session digests, counters, supervisor evidence reference and unknown stopping state. |
| `requester.py`, `delegation_tracker.py` | outgoing request/child identity, ambiguous acceptance and child stopping | Parent/child/action/request IDs and uncertainty; timeout is not non-acceptance. |
| `retention_ledger.py`, retention migrations/functions, `retention_files.py` | first content/configuration bounds, policy floors, blocked access and completed removal | Original clocks/classes/ancestry IDs, effective floors, deletion obligations and observed removal proofs. |

The current broker commits `claim_id` and `state='uncertain'`, and consumes approval,
before sending HTTPS. Preserve that boundary and add the independent journal
barrier before the send. Allocation claims do not prove provider acceptance.
`ExecutionRecovery.reconcile_stopped` releases running capacity only from the
installed supervisor's stable-job evidence; no journal timeout replaces that check.

## Independent custody and registered authority

Use a separately provisioned journal custodian, initially a protected local Unix
socket/process and independent durable storage. Source services cannot edit its
segments, private signing keys, trust registry or accepted checkpoints. The storage
must survive destruction of the primary DB volume in the drill; it is not an
outbox in that DB and not a file inside the archive pool. This does not claim
protection against a compromised trusted host operator or total host loss.

An external protected registry version 1 contains at most 1,024 registrations:

- `authorityRef`: closed `{kind: agent|network|identity, id: UUID}`;
- `streamId: UUID`, positive `activeEpoch`, operator `registryRevision`;
- public `keyId` (at most 128 characters), Ed25519 public key, explicit allowed
  scopes and `active|retired|revoked` state;
- exact allowed source-service identity/UID and independent checkpoint authority;
- protected checkpoint locator and previous accepted epoch/head floors.

Supported scopes are `deletion`, `revocation`, `fencing`, `accounting`, `action`,
`child`, `session`, and `delivery`. Scopes are explicit and never inferred from a
backup signer registration. A key may cover only operator-registered authority
and scopes. Journal client credentials and decryption/signing secrets stay outside
archives. Existing canonical JSON, Ed25519 and protected-file practices can be
reused with separate registries and domain separation.

A protected client profile's `registryRevision` is a minimum accepted live
operator revision, not an exact global revision. Every RPC still checks the
current registered service, signing key, peer UID, scope and state. A newer
operator registry may revoke one producer without forcing unrelated active
readers to rewrite their profiles; a client pinned above the current revision
is denied. Exact stream/epoch and key/trust bindings remain required.

Registry/key rotation requires an operator-authorized monotonic revision and
explicit old/new epoch linkage. Keep historical public verification keys. A revoked
or compromised key cannot authenticate an unanchored suffix by claiming an old
wall-clock date. Unverifiable suffixes stay quarantined until independently
reconciled; replacing a key does not reset usage or release unknown capacity.

## Bounded typed journal interface

All objects reject unknown keys and ambiguous JSON. IDs are canonical UUIDs;
digests are lowercase SHA-256 hex; counters/sequences are JSON-safe integers in
`0..2^53-1`, matching RFC 8785 and the framework's existing JSON bounds; dates
are explicit UTC instants. Reject larger values rather than coercing or resetting
them. No raw payload, configuration schema,
criteria, error text, secret, token, executable path or generic SQL after-image is
permitted.

`JournalRecordV1` has the following signed payload:

```text
version=1, authorityRef, streamId, epoch, sequence, previousHash,
keyId, transactionId, phase, scopes, entities, bindingSha256, data
```

- `phase`: `epoch_open|intent|commit|abort|epoch_seal`.
- `scopes`: a sorted nonempty subset of the eight registered scopes.
- `entities`: at most 64 closed `{family, id, parentId?}` references. Families come
  from the frozen control catalogue; this is not a table/path selector.
- `data`: a phase-specific typed union, at most 64 transition entries. Each entry
  is one of: retained-bound/floor, deletion-request/completion, identity-revoked,
  authority-fenced, allocation-issued/claimed/closed, usage-increased,
  approval-consumed, action-claimed/observed, task-accepted, child-observed,
  session-revoked, coordinator-fenced, delivery-claimed/observed, or
  capacity-observed. Each has only its named IDs, digests, revisions, counters,
  known clocks and finite state/reason codes from the owning contract.
- A commit capsule includes its exact intent hash and transaction binding, typed
  before-revision and after-state/delta. Related approval/action or
  allocation/usage changes belong to the same capsule. A completion records
  observed evidence; an intent or claim never attests execution/cessation.
- Retention policy decreases carry a typed floor and its covered mutation boundary,
  so replay applies it only to existing collections. Increases never rewrite old
  original bounds. Unknown original clocks remain unknown.

Proposed parser limits: 32 KiB per entry, 1 MiB per transaction capsule, 64 entries
per batch, 100,000 rows/128 MiB for a streamed safe baseline. A segment is at most
128 MiB. The operator must configure finite total journal storage separately;
there is no implied allocation from the 20 GiB backup budget. At capacity, deny
new affected transitions and preserve the safety path/owner-visible fault; never
silently evict unresolved records. Use generated identifiers for filenames and
no-follow, ownership-checked descriptors.

Before acknowledging an intent, reserve its worst-case bounded terminal-commit
and checkpoint space durably. New reservations cannot consume that space: filling
the spool must not prevent closing already accepted intents. Disk faults still
deny acknowledgements/effects and preserve uncertainty; capacity is never evidence
of rollback or permission to evict an unresolved record.

Sign canonical payload bytes with a journal-specific domain separator. Hash those
same domain-separated bytes; the next record references that hash. Checkpoints
use another domain separator and cannot be substituted for ordinary records.

The custodian exposes only fixed typed operations:

```text
reserve_intent(authority, epoch, transactionId, binding, scopes, entities)
commit_intent(intentReceipt, typedCapsule)
abort_intent(intentReceipt, authenticatedDefiniteRollback)
read_transaction(authority, epoch, transactionId)
read_checkpoint(authority, freshChallenge)
read_records(authority, epoch, afterSequence, limit<=64)
```

The public `JournalClient.iter_records(after_sequence=0, limit=64)` performs one
bounded read and yields at most that limit; it does not drain a growing tail.
Only an operator-registered reader may read records, and its current scopes must
cover the whole epoch's actual record scopes. Pages never silently filter hidden
records. A typed page binds authority/stream/epoch, cursor/predecessor and current
anchored head, and includes only complete signed records fitting the existing
frame bound. The client verifies the entire page's signatures, canonical hashes,
typed bindings and contiguous links before yielding any record. A fragment is
neither a trusted genesis/baseline nor evidence of coverage or completeness;
recovery must join its known prefix and independently challenged current checkpoint.

An append receipt binds authority/epoch/transaction, sequence and record hash.
Duplicate exact requests return the same receipt; changed binding/content conflicts.
No receipt is an action grant. Operator registration, epoch fencing and key changes
are separate protected operations, unavailable to runtime/worker callers.

## Durability ordering and uncertain commits

An outbox alone cannot reveal a lost unexported tail after primary disk loss.
Require an independently durable intent *before* every covered local mutation:

1. Authenticate and shape-check the proposed operation; choose stable server IDs
   and its binding. Reserve an intent with the custodian, which appends, fsyncs and
   durably advances its protected head before acknowledging. Do not hold DB locks
   during external I/O.
2. Under the existing authority/storage locks, recheck identity, revision, epoch
   and permissions. Commit the owning SQL mutation and its bounded typed journal
   outbox/capsule atomically. The reservation alone never causes the mutation.
3. Outside the DB transaction, append the commit capsule to the independent
   custodian and obtain its durable receipt/checkpoint. Persist the local published
   barrier idempotently. Only then return a success acknowledgement or permit
   dependent dispatch, worker launch, disclosure or externally usable allocation.
4. Every dependent fresh-use guard checks this barrier. Instrumenting only the
   public command callback is insufficient: broker, operator, allocation, worker,
   deletion and direct internal transactions require their own owning hooks.

If DB commit succeeds but journaling fails, retain a pending barrier and deny the
ack/effect; retry from the same outbox and transaction identity. If journaling
succeeds but the receipt/local marker is lost, query the custodian and recover the
same receipt without repeating business mutation or dispatch.

An ambiguous COMMIT never becomes `abort` because a caller timed out. Resolve only
against the still-authoritative primary DB after fencing old writer generations
and establishing that an old transaction cannot still commit. A restored DB's
missing row/outbox is not such evidence. Otherwise retain `uncertain`, quarantine
the affected scope, and preserve obligations. An expired reservation or lease is
not proof of rollback, non-execution or stopped work.

Deletion needs distinct phases: durable access-denial/removal obligation, observed
local deletion, then durable completion proof. A journal failure must not revive
access or delay an already-required expiry. If deletion already occurred but its
external proof is pending, keep the obligation uncertain and report failure; do
not fabricate success or release physical/publisher quota from mere absence.

## Completeness and anti-rollback

`JournalCheckpointV1` is a separately signed closed object:

```text
version, authorityRef, streamId, epoch, keyId, checkpointRevision,
headSequence, headHash, completeThrough, coverageScopes, baselineHash,
stateRoot, unresolvedCount, previousCheckpointHash, challenge, issuedAt
```

`completeThrough` covers only a contiguous prefix whose intents have terminal,
consistent commit/definite-abort outcomes. It cannot omit in-flight transactions.
A signed head without capture coverage or completeness is not a current ledger.
V1 may conservatively quarantine the whole authority when required scopes are
incomplete; later per-entity relaxation needs explicit dependency closure.

Maintain an independent protected latest-checkpoint anchor, outside backup and
journal-segment restoration. A restore generates a fresh challenge and obtains
current custody/checkpoint evidence, compares registered epoch/revision/head floors,
validates every link from the trusted baseline, and rejects missing sequence,
forked same-sequence hash, rollback, scope substitution and unexplained epoch reset.
An archive-carried or replayed old signed checkpoint is never the current anchor.
If current custody, anchor or covered suffix is unavailable, allow quarantine-only
inspection; do not enable affected authority.

Enroll capture with an explicit fenced epoch and a streamed safe baseline. Record
which owning transitions were instrumented and from which epoch/sequence. A new
signed snapshot does not make pre-instrumentation activity complete. Pre-existing
unknown jobs/effects remain unknown. Compaction may replace a complete prefix only
with an independently anchored safe state snapshot retaining all relevant spent
IDs, floors, tombstones and unresolved obligations. It cannot discard an uncovered
suffix or reset counters. An epoch rollover must link the prior final head or
explicitly retain its unresolved obligations after protected fencing/retirement.

## Reconciliation and implementation slices

The staged baseline implementation now supplies an actual database fence and a
bounded control snapshot. The protected cluster operator disables connections,
terminates other source sessions, rejects prepared transactions and retains only
the strictly read-only exporter. A new repeatable-read transaction then exports
the fixed control DTO catalogue, without configuration bodies or private work
payloads. Failure leaves the database fenced; the SDK never resumes writers or
infers that physical workers/effects stopped.

Baseline format1 limits the artifact to100,000 records/128MiB and each canonical
frame to1MiB. It binds the original fence observation, authority/stream/epoch,
retained journal head, schema/table set, family counts and hashes. Protected
operator registration pins the complete file hash against the actual retained
head. An independent monotonic registry floor prevents removing/replacing that
baseline in the same epoch. Separate private storage has an explicit budget;
baseline bytes cannot consume accepted journal terminal reservations.

An active reader registered for all eight scopes can fetch signed byte ranges
(at most256KiB each) after a fresh challenged checkpoint. The recovery SDK checks
contiguous offsets, EOF, file hash, canonical DTOs/counts/root and manifest/head
bindings before atomic local publication. The installed tracer retrieves actual
records after source-volume destruction and deletion of the source artifact,
preserving a real independently reserved unresolved intent. Producer and
insufficient-scope reader disclosures are denied.

This is a registered historical baseline, not completed capture-epoch activation
or latest-state replay. Checkpoints can now advertise baselineHash, while
coverageScopes stays empty and their latest stateRoot remains absent. Existing
unresolved transactions are not settled or discarded. The baseline's own row
root does not assert that all later owning mutations were captured. The recovery SDK now joins those exact baseline bytes to a later challenged
full journal, preserving both the pending-at-baseline and still-pending sets.
Optional accepted head/hash/revision floors and both independently read heads
must match the same history. The installed tracer spans actual source SQL before
the baseline and its delayed independent terminal after it; unrelated uncertain
intent remains pending. This assembles authenticated replay inputs without
pretending the suffix alone supplies earlier intent context.

The operator can now materialize that baseline into separate passive quarantine
projection rows with a root and pinned baseline/head provenance, leaving the
archive immutable. Accepted-prefix checks and all projection rows/root publish
in one SQL transaction. The first typed replay handles coordinator fences,
including the exact already-in-baseline SQL/delayed-terminal case. Shared local
credential denial revokes saved sessions/leases without changing job lifecycle
or releasing holds. Unsupported suffix terminals are retained and explicitly
counted as deferred, so projectionComplete remains false and no coverage scope
is granted. Reader-only bounded pages bind their cursor to one projection root.

Identity-denial replay now forms an additive exact identity-key union. Known
baseline SQL timestamps survive a matching terminal after the cut; capsule-only
denials expose an unknown timestamp rather than inventing history. Projection
row/frame/aggregate bounds apply to the materialized union independently of
input budgets. Actual later source revocation and a deferred PostgreSQL commit
fault qualify preservation of an older root, explicit stale-head status,
successful changed-root replacement and rejection of the old valid cursor.

Retained-content replay now joins full-prefix committed original plans and
obligation/removal bindings to post-baseline floors. It preserves collection
clocks/digests, only shortens local deadlines and propagates the frozen flat
ancestry. Unknown revision coverage and unsupported new collection ledgers stay
deferred. Confirmed inline original/derived first intents after the baseline cut
now reconstruct only historical control/retention facts, with baseline-owner and
collision checks. A later terminal on an older intent cannot resurrect omitted
rows. Unterminated plans remain unresolved, payloads stay absent and accounting
stays conservative. Initial consent is historical, not current permission.
Observed source-local removal requires exact parent binding/deadline;
it neither follows from absent payloads nor releases restored quota. Preparation
is bounded before SQL; class/revision floor indexing avoids repeated floor scans.

The remaining implementation chain is complete typed state projection,
qualified capture/epoch closure and owning coverage, live dependency
reconciliation and a proven-safe operation leaving quarantine, followed by
integrated qualification and the ticket31 PR.

1. Quarantine import/authentication and protected read-only inspection; all scopes
   without trustworthy current evidence remain blocked.
2. Registered custodian, signed record/checkpoint parsers, independent intent and
   commit barriers, replay/rollback/gap/fault/restart cases. No broad readiness claim.
3. Instrument deletion/revocation/fencing/session transitions, then
   accounting/approval/action/child/delivery transitions at the owning seams above.
   Mark coverage only after each complete write and fresh-use path is qualified.
4. Overlay current complete evidence on restored safe control state. Apply current
   deletion, revocation and fencing; do not restore deleted content or lower spent
   usage. Missing/latest-unknown ledgers quarantine their dependency closure.
5. Requery live identity/membership and original-owner content authority; reconcile
   supervisor, allocations, child tasks and external effects through the existing
   authenticated adapters. Journals supply evidence, not new permission. Unknown
   external outcomes keep reservations and spent claims. Only explicitly proven
   safe operations may leave quarantine.
6. Run the specified isolated disk-loss drill and record actual RPO/read-only RTO,
   denial, fault, restart and later integrated qualification evidence.

No further user decision blocks this design or the quarantine-first slice. Exact
schemas, profile paths and adapter boundaries are routine implementation choices
within the approved model. If an actual source cannot provide current independent
capture coverage, the prescribed result is quarantine, not an inferred exception.

## Current inline observation boundary

First-original registration now pins a closed collection plan in independent
custody before source payload SQL. Stable owner/content/classification/class/
consent/absolute-deadline inputs identify the first plan across a crash and retry;
the first collection clock, policy revisions, metadata hash and effective bound
cannot be refreshed by retrying. Source enrollment precedes custody and survives
rollback of the content transaction. Payload, lineage and its local relay commit
atomically; usable content requires the matching independently durable terminal.
Current owner, profile and policy revisions are rechecked after external I/O.
Existing legacy collections gain no invented first clock. Bounded derived and
first-file collection and original-content floor slices now have component
evidence; task/transitive/file-floor families and complete deletion coverage
remain pending as detailed in `31-source-coverage.md`.

The expiry publisher revalidates an exact completed first-collection obligation
against current custody before reusing it. Changed bounds need a separate record;
pending collections are never completed speculatively by the observation path.

Mandatory cleanup runs without custody RPCs. A separate bounded publisher and
fixed service task retry actual SQL removal evidence; profile failures remain
visible after cleanup. Reconstructed post-removal obligations do not attest
independently pre-existing intent. This partial observation path leaves coverage
empty and authority quarantined. The approved first-collection, policy-floor and
other owning-boundary capture requirements above remain pending.

Network membership projection now uses exact safe source DTO hashes to anchor
a committed suffix chain to the baseline. It accepts the already-in-baseline
SQL/delayed-terminal case once, verifies contiguous identity/revision/state/clock
links and materializes only confirmed later revisions. Absent enrollment rows
remain deferred; pending changes supply no inferred result. Historical approval
never substitutes for current membership verification. The normal passive target
publication transaction and output budgets still own these rows. Broader command,
event, membership observation/conflict capture and live authority reconciliation
remain separate incomplete dependencies.

Root allocation capture now has a separate recoverable plan/capsule subtype so
historical canonical serialization remains intact. Its closed binding and frozen
numeric control limits supply reconstruction facts omitted by legacy hashes.
Capability reference identities have the same2048-byte/NUL bounds as the control
catalogue; descriptive limits metadata and configuration bodies are absent. The
source rechecks these facts in its owning CAS. New variant SQL explicitly stores
the first issuedAt as goal.updatedAt, preserving a known logical transition value
without inventing a later recovery clock or claiming a commit time. Legacy
retries preserve their original type and source clock behavior. This closes an
input gap for allocation projection; it is not completed accounting replay,
complete source capture, epoch qualification or live authority reconciliation.

Allocation projection now reconstructs confirmed recoverable root creations and
joins their signed source-record hash chain to exact baseline revisions. Known
goal counter/revision deltas preserve cumulative charges; reservation changes
require committed source observations. Legacy claims with unchanged inherited-profile
hashes reuse the original numeric controls. Legacy changed-limit/missing-fact or unjoinable
histories reject replacement before SQL rather than falling back to an older
baseline and erasing already projected usage or holds. The earlier valid root
remains visible with stale accepted-head status. Missing proposed mutations stay
in the separately durable accepted journal.

A reader-only uncertainty SDK now exposes those pending signed intents as
possible mutations, explicitly marking their source outcome unknown. One SQL
snapshot anti-joins terminals within the accepted prefix; bounded pages and
accepted-head cursors support offline inspection and reject stale pagination.
This preserves uncertain reservation evidence rather than treating omitted
allocation rows as nonexecution. It supplies no current admission authority.

Recoverable claim capsules now retain the exact frozen named numeric limits in
the independently pinned first plan, excluding descriptive profile metadata.
The complete transition/signatures bind these values; retry identity excludes
proposed limits so a retry recovers the original variant and clock. The owning
source repeats numeric facts with its full-profile hash and revision CAS before
claim SQL. Typed request/intent/receipt/terminal unions preserve both signed wire
shapes. Projection uses confirmed new numeric controls; old claims with changed
hashes remain incomplete and preserve prior accounting. Upgrade custody/readers
before enabling new producers. An old parser rejects the new variant before
claim SQL rather than silently dropping reconstruction facts.

Confirmed file plans/completions now supply passive origin, retention and artifact
controls. First intents must follow the baseline cut to create omitted rows;
delayed terminals preserve already-observed baseline SQL exactly once. The signed
completion fixes historical availability, size/digests/binding and a full byte
hold. Local storage IDs and staging/current artifact SQL deadlines absent from
capture remain explicitly null under the existing nullable frozen DTO. No bytes,
locators or later releases are invented; aggregate storage remains conservative.
Pending plans stay independently retained and produce no confirmed file rows.

Derived inline capture can join completed original file parents through current
authenticated metadata, never through an inline byte API. Both custody and restore
require the earlier committed file transaction and original producer/owner/
classification/first bounds. Original-inline floors do not certify file-family
coverage. Latest file/stream lifecycle, broader derivations, complete scopes and
live reconciliation remain required before fresh authority is enabled.

Action projection now joins confirmed first broker claims, atomic owner-grant
consumption and safe observed receipts to exact baseline identities. Known
claimed clocks survive; omitted source clocks remain null. First intent must
follow the cut to create an omitted row, so delayed terminals cannot resurrect
older missing controls. Granted baseline records validate before and after
hashes; consumed baseline records anchor the signed after hash. Missing proposal/
grant metadata produces explicitly partial
consumed controls, preserving known immutable fields and never inventing a
grantor, creation time or original expiry from the effective approval ceiling.

Full-prefix validation rejects duplicate claims, approval reuse and observations
whose exact claim hash/producer or ordering does not match. Source receipt digests
are reconstructed from their closed safe fields. HTTP success remains an unknown
effect and a spent uncertain action, without parameters, results or any resend.
Preparation precedes target SQL; conflicts cannot erase an earlier published
claim or consumed approval. These are passive controls only. Complete owning
action/approval capture and live authoritative effect reconciliation remain
unfinished dependencies of fresh restored work.

Checkpoint creation projection reconstructs the exact signed safe checkpoint DTO
and immutable task/job/input/ledger/validator/source bindings. A first intent
after the baseline cut is required to add an omitted checkpoint. A delayed
terminal joins already-observed baseline SQL without charging it again. Existing
consumption and stricter or unknown deadlines survive unchanged. Unjoinable
history rejects replacement before target SQL, preserving earlier rows and holds.

New checkpoint storage holds are the componentwise maximum of baseline usage
plus unique new checkpoint charges and the source aggregate observations for
those new checkpoints. Historical pre-baseline totals do not re-inflate current
baseline usage; loss of state bytes supplies no refund. These are conservative
holds, not a complete latest-storage ledger or remaining-balance proof. No state
bytes, worker stopping outcome, capacity release or continuation authority is
reconstructed. Worker launch and other unsupported transitions remain explicitly
deferred, and all capture scopes remain uncovered.

Recoverable first-launch intents now bind a frozen safe task before-state in
addition to the existing full source hashes. A new terminal retains the safe
after-task/job/session records and actual atomic capacity revisions/counters.
Private validation state, inputs, configuration bodies and session authenticators
remain excluded. Deferred delivery-envelope and worker-input digests seal
different objects and are retained separately. Recorded waiting/ready progress
does not replace the ordinary source launch authority checks.

Capacity revision is observed under the owning SQL lock, rather than pinned
before external custody: unrelated concurrent work must not strand the first
launch intent. The existing trigger increments it exactly once for launch SQL.
The first task snapshot repeats under source CAS; exact legacy first plans keep
their original bytes/IDs and cannot gain omitted facts. Upgrade strict custody
and readers before enabling new source facts. New relay charge is96KiB for at
most64KiB canonical terminal plus bounded receipts/row metadata; job/control and
output reservations remain32KiB/16MiB.

Passive first-launch replay requires exact baseline task/request/capacity joins,
orders by source capacity revision, and creates omitted jobs only from first
intents after the cut. Existing exact after-state avoids duplicate charges.
Unjoinable state preserves the previous projection. New jobs have no channel
authenticator and the common publisher revokes their sessions without claiming
execution stopped. Shared storage holds sum unique launch/checkpoint charges
before taking source aggregate floors, so independent charges compose without
double-adding an aggregate. Legacy missing-fact launches and later worker
transitions remain deferred; complete accounting and fresh authority remain
unproven.
