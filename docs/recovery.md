# Restore control records into quarantine

Ticket31 closes on conservative restore: all uncovered scopes remain quarantined
and fresh work stays denied. Finished capture/inspection guards remain enabled;
they grant no complete scope coverage. Complete capture is tracked in
[41–48](../.scratch/framework-implementation/31-source-coverage.md), qualified epoch/
latest-state/live reconciliation in [49](../.scratch/framework-implementation/issues/49-recovery-epoch-linkage-and-reconciliation.md),
and positive proven-safe enablement in [50](../.scratch/framework-implementation/issues/50-proven-safe-restore-reenablement.md).
The A55/A77/A82 mappings are partial component evidence, not acceptance pass claims.

The operator restores to a fresh, separately provisioned private PostgreSQL
database. Use a database-owner import identity and a different read-only identity.
Keep the protected restore profile, target marker, decryption identity and trusted
backup-signer registry outside the archive directory. The profile chooses the
target; an archive cannot choose connection settings, executable paths or keys.

```sh
mycelial backup restore --quarantine --config /protected/restore.toml --backup-id UUID
mycelial backup restore-status --config /protected/restore.toml
mycelial backup restore-inspect --config /protected/restore.toml --family work_capacity
```

The import checks signatures, ciphertext and decrypted-content checksums, absolute
expiry, supported schema and the closed control record catalogue. SQL commits
only after the whole stream authenticates. Configuration bodies are unavailable
until current original-owner permission and recovery evidence permit their use;
excluded private payloads do not reappear. The target contains passive quarantine
tables and does not start ordinary service writers, dispatch or egress.

Status and bounded control inspection need only the reader database credentials
and the independently published target marker. They do not need the archive,
decryption identity or import password. A matching marker and committed metadata
recover status after a lost success reply. A marker without matching committed
metadata is an uncertain import attempt: it proves neither success nor rollback.
Do not delete the marker to infer a safe retry or reuse an occupied target.

# Independently retained recovery evidence

Journal producers and read-only recovery clients authenticate with distinct
operator-registered identities. The Unix kernel peer UID and separately pinned
Ed25519 keys must both match. The custodian owns independent private storage and
an independently retained latest anchor; producers and readers cannot edit either.
Backup signing and decryption identities grant no journal or fencing authority.

The custodian signs bounded typed records and challenge-bound completeness
checkpoints. It acknowledges an intent only after reserving terminal space and
fsyncing its record and anchor. A full spool denies new work without evicting
unresolved intents or consuming the space reserved for their terminal records.
Exact retries recover the same receipts. Changed bindings conflict. An expired
lease or failed call cannot convert an ambiguous transaction into a definite abort.

A contiguous signed prefix proves custody mechanics. Source capture coverage,
trusted baseline and current reconciliation are separate requirements. Until those
requirements are satisfied, checkpoints advertise no coverage and restored work
stays quarantined. Missing latest usage, action, child or deletion history cannot
prove unused allowance, non-execution or stopped work. Unknown effects retain
reservations and tombstones. Current membership, identity and original-owner
permissions still require their own authenticated checks.

The local Linux compatibility tests are component evidence. They do not establish
the reference-host workload, sandbox or release gates, or promise a deadline for
resuming uncertain external work.

## Inline expiry observation slice

With an explicitly configured recovery producer, the retention SDK publishes
bounded inline-content expiry obligations and observed local removal separately.
Records contain immutable content/metadata digests, original/effective clocks,
local ancestry and actual reclaimed-byte counts; private payload values are
excluded. A removal record is local logical evidence, not remote or physical
erasure. Source-local publication markers are deliberately excluded from backups.

The cleanup SDK `poll()` performs no custody RPC. It commits required cleanup
before checking local publication progress or reporting a profile failure. Pending
evidence sets retention status to `cleanup_failed` and returns the fixed SDK
fault `journal_capture_pending`. The separate `publish_recovery()` SDK publishes
at most 64 actual SQL removal proofs per call; a fixed server task runs it
independently of cleanup, so stalled custody cannot delay the next cleanup batch.
A subsequent cleanup poll recomputes health after successful publication.

An obligation reconstructed after removal is evidence from retained authoritative
bounds and an actual SQL removal proof. It does not prove that independent
intent existed before removal. This observation slice grants no completeness
coverage. Once enrolled, removing or substituting the producer profile is an
explicit capture failure. This SDK slice does not establish
capture coverage for other deletion paths or content families. Journal checkpoints
continue advertising empty coverage and restored work remains quarantined.

## First-original collection capture

With a configured recovery producer, original-content registration independently
reserves its first collection plan before committing payload SQL. Retrying the
same owner, content, classification, content class, consent and absolute deadline
recovers the first plan. It preserves the first clocks, policy revisions and
metadata digest; retrying cannot extend retention. A changed binding conflicts.

The source rechecks current owner, policy and pinned producer after custody I/O.
Content remains unavailable until its committed plan has a matching independent
terminal receipt. Enrollment survives rollback of the content transaction, so
omitting the producer profile after a crash cannot silently bypass capture.
The expiry publisher reuses an exact verified completed obligation and separately
records observed removal. Legacy, file and other derivation variants still need
their own evidence. Task derivations bind an uncaptured task parent (below). This
slice grants no completeness.

## Derived inline content

Derivation from committed captured local originals retains a separate first plan
before payload SQL. It binds each parent's exact identity, digests, first clocks
and inherited bound, and preserves request order plus canonical ancestry. Retry
keeps the first derived metadata and clock. Live parent and policy checks run
again after custody I/O; expired or changed evidence cannot refresh a lifetime.
Payload, lineage and relay commit together, and terminal custody precedes a
readable result. New-recipient permission still requires its original-owner flow.
Task, file and transitive-source variants remain uncovered.

## Task-derived inline content

`OriginStore.register_task_derivation` under an enrolled producer profile pins a
separate first plan (`task_derivation_planned`) before payload SQL. It binds the
accepted task's observed input collection clock, input delete-by, each provenance
binding's delete-by and a SHA-256 digest of the provenance. It never stores origin
values. The task parent is marked `parentCaptured: false`: no task-input capture
exists yet, so custody records it as an observation and does not verify it.
Explicit sources follow the derived rule. Each must be a committed captured local
original or completed file collection, otherwise `source_evidence_missing` (409).

The child's lifetime never exceeds any task or explicit-parent bound. Retry keeps
the first clock and metadata. A changed task observation, parent, policy or bound
after custody I/O refuses instead of refreshing the plan. Payload, lineage and
relay commit together, and terminal custody precedes a readable result. A target
holds only one first-collection phase, so switching between original, derived,
file and task phases for the same content is a custody conflict. Result export
still refuses under capture, because worker results themselves are uncaptured.

## Owner consent changes

`OriginStore.set_consent` captures enrolled owner consent changes as
`content_consent_changed` records. The record binds the content digests, both
revisions, and the owner decision. It contains no content or explanation.
The source reserves independent intent before the owning CAS transaction.
The CAS and immutable relay commit together. A grant requires verified terminal
publication before acknowledgement or dependent fresh use.

An exact captured retry returns its original transition. A later owner decision
remains effective. The earlier acknowledgement never grants current permission.
An unpublished or forged grant cannot pass the content read guard.
Inline enrollment and file-only enrollment both require capture after profile removal.

Custody failure cannot delay an authenticated local withdrawal. The source applies
the denial and retains an irreversible capture gap. Later publication uses
`captureMode: observed_denial`. It does not claim independently prior intent.
A preallocated gap marker preserves denial when relay quota is exhausted.
The separate bounded publisher retries proof. Cleanup performs no custody RPC.
The owner sees pending capture while the gap remains unresolved.

The passive restore projection keeps each signed denial, and a replayed grant never opens
a denial. Complete latest-state reconciliation remains required. These records grant no source coverage or restored work.

## First owner-original files

An enrolled file producer pins the first owner-original plan independently before
staging SQL or copying bytes. Staging and its bounded relay commit together;
checksum verification, file fsync and durable publication precede the atomic
availability/completion transaction. Only its independently durable terminal
permits acknowledgement and content reads. A receiving reservation alone never
attests availability.

If publication fails after availability commits, retain the file, physical quota
and immutable completion for exact retry. Mandatory expiry cleanup continues
without custody RPCs. The completion survives payload removal and may finish
historical publication later; that grants no current read or recreated copy.
File floors/removal capture and broader provenance families remain incomplete.
No source completeness or fresh restored authority is granted by this slice.

## Current denials in quarantine

The protected operator SDK applies current independent evidence with
`restore_denials.apply_restore_denials(settings, journal_profile=Path(...))`.
Supply the existing marker-bound restore settings and a separately registered
journal reader profile. The journal reader needs the whole epoch's actual scopes;
backup signing and decryption credentials confer no journal authority.

The operation challenges current custody and verifies a bounded complete chain
from genesis to that checkpoint, including signed intent/terminal relationships.
It pins the reader profile, stream and epoch and persists monotonically accepted
head/hash/checkpoint floors in separate quarantine tables. A missing prefix,
different authority, changed profile or rollback fails closed. Reads are bounded
to 300,000 records, 512 MiB of encoded records and 30 minutes. Source capture
coverage and a trusted baseline remain separate requirements.

`inspect_restore_denials(settings, ...)` exposes bounded committed evidence.
`inspect_effective_restore(settings, family, ...)` applies local revocation to the
inspection view, at the instant local revocation was recorded. Persisted
projections apply the same session and lease revocation but keep restored
approval, allocation and disclosure clocks as history:

- Every restored worker session is unusable and every coordinator holder is cleared.
- Pending or granted approvals become expired, and restored allocation and
  disclosure lifetimes end. A missing approval or allocation lifetime ends at
  revocation; a NULL disclosure window, which held no authority, stays NULL.
- Consumed approvals, allocation claims, charged units and held reservations stay
  as archived.

Every change only narrows authority: no lifetime is extended and no spent state is
reset. Job lifecycle and uncertain action claims remain preserved, because
revocation is not stopping evidence. Existing raw inspection continues exposing the
immutable imported DTOs. The application report also counts accepted checkpoint
state removals and the pending or granted approvals and allocations whose
still-open lifetimes the restore ends.

Local invalidation persists before custody I/O. A custody failure preserves
previously accepted denials and effective inspection. This step grants no source
completeness, content rehydration or fresh-work authority; readiness, dispatch and
egress remain disabled for all scopes.

## Captured request units and provider claims

With an enrolled accounting producer, root goal-plan issuance retains its first
allocation identity and clock independently before source SQL. Its cumulative
charge and source relay commit together; independent terminal publication precedes
acknowledgement. A definite, unchanged initial unclaimed unit can close after its
acceptance window, with the closure published before reusing its outstanding slot.
The spent unit and original identity remain retained.

Provider claims likewise pin the first claim clock and exact record fingerprint,
then publish their terminal before acknowledgement. A pending claim blocks fresh
consumers; an exact retry reuses the original claim without a second charge.
Finishing a historical publication after expiry grants no fresh admission.
Unknown acceptance remains held. Legacy/changed records and other accounting
transitions need their own complete evidence; no source coverage is granted here.

First provider observations on unchanged captured root claims likewise retain
their exact decision and before/after revisions before source SQL. Terminal
publication precedes acknowledgement or reuse by allocation/planning consumers.
The existing provider callback uses its provider claim scope. Live reconciliation
of negative provider decisions instead queries the configured provider and rechecks
the requesting peer and current membership under the source locks after external
I/O. An absent provider record does not release capacity. Cumulative request usage
is unchanged by a negative decision; restart retries the same observation.
Root-side accepted-task lifecycle reconciliation is described below; inherited
accounting and complete owning capture remain pending.

## Independently retained broker claims

The first policy-allowed broker claim, without an owner approval, reserves an
independent action intent before source SQL. Its claim and immutable relay commit
together; terminal publication precedes HTTPS and successful claim acknowledgement.
The capsule contains bounded identities and digests, not action keys, parameters,
paths or credentials. The action's existing random UUID also identifies its sole
irreversible claim; this identifier grants no permission to send it.

Permanent source enrollment prevents omission of the custody profile. The owning
claim lock rechecks enrollment after live membership I/O, including callers that
started before another producer enrolled the source. A pending terminal blocks
duplicate execution acknowledgement and sending. Approved read-only `inspect`
continues reporting uncertain state. Its historical `dispatchedAt` field records
the local claim clock and does not prove an HTTP send or business effect.

An exact `execute` retry can publish an already committed relay outside SQL,
then recheck the caller's current context before returning publication-gated
status. This progress needs only retained control evidence, even after original
parameter expiry. It never repeats the claim or HTTPS, changes the original claim
clock, or refunds accounting. Concurrent retries join the same independent receipt,
including after process loss between independent commit and the local marker.

An owner-approved claim follows the same custody ordering. Its independent
reservation binds the exact granted record, revision, original effective expiry
and action/policy hashes. The owning SQL transaction consumes that grant exactly
once together with the claim and immutable relay. The terminal retains the actual
consumption clock and after-record hash; these observations cannot be substituted
for an owner grant. Current grant validity is checked again under the claim lock
and immediately before HTTPS.

An exact `resume_approval` retry can complete only the retained claim's pending
publication, then reauthenticate its caller. Concurrent retries cannot consume
again, renew the grant, or send HTTPS. A failure after consumption but before
publication leaves the effect unknown and its claim spent, including when no
send occurred. Unknown outcomes remain explicit.

Claimed-action outcome receipts now have a separate independent observation
barrier. Its reservation binds the known finite outcome/effect/status and the
original published claim hash. The owning SQL transaction chooses the actual
receipt ID, observation clock and receipt/result digests, retaining its immutable
relay atomically. The full terminal signs those observations before receipt
acknowledgement; execution/resume retries can publish the exact retained receipt
after payload expiry without repeating HTTPS. HTTP success keeps the business
effect unknown. Historical legacy claims with uncaptured receipts gain no invented
outcome history. The final receipt lock also rechecks enrollment after preparation.

This partial claim path supplies no action-scope completeness or trusted recovery
baseline. Proposal/grant lifecycle capture, authoritative outcomes and complete
effect-ledger reconciliation remain pending; restored work remains quarantined.

For an unchanged first available owner-original file, existing generic deletion
obligation/completion records bind the original file plan's content/metadata hashes,
ancestry and clocks. File namespace disappearance is observed separately from SQL
provenance removal: the generic reclaimed-byte field counts provenance metadata,
not file length. Read-only storage failures preserve reservations and cleanup health;
paused custody does not delay mandatory local cleanup. Source loss after unlink but
before SQL commit preserves the reservation until retry finalizes actual proof.
These checks qualify that bounded path; they add no new wire type or scope coverage.

## Original retention floors

The separately privileged operator SDK `operator.reconfigure_retention(...)`
accepts a stable operation UUID and a dedicated deletion-scoped journal producer.
It binds all five proposed periods and the actual authority/owner, independently
retains the original-content floor before covered SQL, and publishes its terminal
before acknowledging success. Exact retries preserve the operation. A later
increase preserves shortened existing deadlines. An enrolled policy update needs
the exact operation row bound to its real SQL transaction.

Custody unavailability still applies restrictive local changes and reports
`journal_capture_gap`. That gap remains explicit after restart; subsequent
publication cannot invent pre-mutation intent. Cleanup accepts stricter committed
DB periods under an older, longer runtime file. A shorter local file still needs
privileged synchronization. Current floor evidence covers captured originals;
task, file, derived, history and configuration coverage remain pending.

## Reclaimed source relays

A source agent deletes a local relay only after the custodian returns its exact
terminal. The custodian's record is never deleted by this, so the journal chain
stays complete, and restore reads that chain and not the local relays. Every
recovery scope stays uncovered, and restored work stays quarantined.

- A 2 KiB tombstone with the signed custody receipt replaces the relays of closed
  work. Each read of a tombstone verifies that receipt again.
- Tombstones and relay charges are not exported. A restored database has none,
  and it can't reuse one from the source.
- A source reader that needs a deleted relay asks the custodian for the exact
  record. It is refused when the custodian doesn't answer.
- The rule of each relay kind is in the
  [service guide](toolchain/services.md#relay-reclaim).

## Independently retained network membership changes

Network membership management can now retain exact revisioned changes through
independent custody. A typed intent precedes source SQL; the membership revision,
command and event commit with one immutable local relay. Independent terminal
publication precedes successful acknowledgement and fresh approved status,
directory or configuration-provider use. Private reasons remain in expiring
source history; journals retain only closed identities, states, clocks and hashes.
Source-local intent and terminal receipts undergo protected-key verification.
A non-NULL or well-shaped local marker alone is insufficient evidence.

Permanent enrollment binds the actual network database role, protected profile
and OS UID. Uncaptured pre-enrollment approvals have no invented history and fail
closed after enrollment. Runtime SQL cannot rewind a member to a historical
published approval or reuse its command/event. Captured changes must move forward
through the owning lifecycle with the relay bound to the prior revision/state.

An exact command retry recovers publication without repeating management changes.
Concurrent retries join the same terminal, including source death after independent
commit. Historical command replay after suspension/removal does not reapprove the
member. Covered event publication also waits for its terminal; notifications never
replace authenticated live membership queries. This bounded capture family grants
no revocation-scope completeness, capture baseline or restored fresh-work authority.


Coordinator fresh-use barriers also authenticate all retained fencing receipts,
including older generations. A newer genuine receipt cannot hide an older
malformed local terminal. Verification is bounded to the existing 1,024-relay
budget and checks signatures, transaction/capsule bindings and exact requested
generation. Invalid evidence denies use after lease expiry; it does not become
an abort, stopping proof or permission to discard the older independent intent.

With fencing capture enabled, acquisition reserves a stable intent for the
exact holder and next generation. The generation and its relay commit together.
Pending publication denies renewal, inbox processing, enqueue and dispatch.
The original process can recover its acknowledgement within the original lease
deadlines. Another process can publish the relay and wait for lease expiry.
Renewal extends only the current live holder's deadline.
Expiry denies use locally and preserves unresolved evidence.
After an overdue pre-SQL attempt, a later poll can reserve a new holder.
The old intent remains unresolved.

The installed `enroll_coordinator_capture` hook pins the protected profile to
the actual source database. Qualified epoch activation joins this pin with the
protected baseline and independent journal.

The custodian retains signed proof of each effective protected registry revision
after the initial registry floor. The proof contains the exact prior and next
revision and registry digest. The custodian writes the intent, atomically
advances the floor and then publishes the signed terminal. Pending proof blocks
RPCs. Keep the exact protected proposal in place for retry.
The separate proof files preserve per-authority journal heads.

Membership approved-use and new management-plan guards verify the affected
member's entire retained receipt history, bounded by the existing 4,096-relay
budget. Newer authentic revisions cannot hide an older pending or malformed
terminal. This verifies retained evidence integrity and does not establish a
pre-enrollment baseline or complete revocation capture.


First original inline content-use guards authenticate retained collection receipt
pairs and the exact independently pinned plan before selecting private bytes.
Non-NULL local progress alone cannot release content after a source crash.
Mandatory expiry/removal stays separate and remains usable during custody faults.


The supported inline-derived family likewise authenticates retained receipt pairs
and its deterministic derived-content transaction. A readable parent does not
replace the child's independent terminal; parent ancestry and inherited expiry
checks remain required.


First-file manifest and stream access also authenticate the saved receipt pair
and validate retained availability completion against the pinned copy plan and
intent. Invalid local progress cannot allocate a stream or expose the file, and
required local expiry remains independent of custody availability.


Broker claim publication guards authenticate both retained receipt signatures and
the exact claim/action transaction before execution-call acknowledgement or
dependent use. Outcome capture also authenticates its prerequisite claim before
using that terminal's record hash. An unsigned local marker grants no new send,
consumption or acknowledgement; uncertain read-only inspection remains separate.


Outcome acknowledgement similarly verifies its retained receipt pair, exact
observation transaction, authenticated prerequisite claim and original stored
receipt/status/result digests. This authenticates an observation; HTTP success
still grants no authoritative business-effect conclusion or repeat permission.


Allocation observation guards authenticate both retained receipt signatures and
the exact typed decision/transaction pair before exposing released capacity.
Admission and capacity inspection check the goal's full retained observation
history within its existing 4,096-record budget. A later valid observation cannot
hide an older invalid terminal. Planner release checks retain occupied steps when
publication or its protected verification profile is unavailable; this uncertainty
does not prevent required expiry. These checks establish no complete accounting
coverage or authority to resume restored work.


The first captured unclaimed-allocation closure family also authenticates both
retained receipts, the exact closure capsule and deterministic transaction before
its released slots can support new allocation authority. Its full per-goal history
is checked within the existing 4,096-closure budget. Local progress cannot replace
independent terminal custody, and the original elapsed window and cumulative
charge are preserved.


Live allocation reconciliation can retain the addressed provider's first accepted
task observation while that task is open and uncancelled. It verifies the real
request/task identities and accepted terms through the configured authenticated
peer, then uses the existing independent observation capture and publication
barrier. The exact task reference and original acceptance clock survive retries.
The request unit stays spent and reserved. After that acceptance is captured,
separately typed task reconciliation can close continuation and later release the
hold. Each transition binds the exact previous independently committed receipt,
source revision/hash, task identity and authenticated provider safety facts. The
existing stopping/settlement rule determines release: unknown child stopping or
external effects retain the hold. Cumulative request usage never decreases.
Task revisions cannot roll back or change core facts at the same revision; child
and external-effect observations may advance independently at that revision.
Independent intent precedes SQL, and authenticated terminal publication precedes
acknowledgement or slot reuse. Pending or malformed local progress denies reuse.
These are root-side observations, not capture coverage of provider acceptance,
worker sessions or the authoritative effect adapter. Legacy/missing prerequisites
remain unavailable. Schema49 classifies the bounded immutable source relays as
excluded progress; it does not add them to control archives or declare a complete
accounting scope.


A provider configured with a journal can now independently capture its first
policy-allowed acceptance. Custody pins one original server task ID and exact
request, terms, allocation-claim, policy and limit bindings before SQL. Admission
then repeats the online claim/disclosure and final authority checks; the actual
acceptance, task and immutable relay commit together. Signed terminal publication
precedes request/task acknowledgement, task input or continuation/worker use, and
owner task/result reads. A bounded publisher retries source progress without
accepting again or changing the original clocks. Cold restart establishes outgoing
token trust through the protected client before the existing locked scope check.

The new provider enrollment is permanent and actual-database bound. Missing or
substituted profiles, absent capture for a legacy task and pending/malformed
publication deny fresh use. Required stopping/expiry runs independently of the
fresh-use gate. Schema 50 classifies enrollment/relays as excluded source progress.
Owner-approved acceptance uses a separate combined plan and observed capsule,
preserving the signed policy-allowed format. Custody requires both action and
child producer scopes and pins the exact grant before-state and first task. The
owning transaction consumes the grant once and commits acceptance, task and
immutable relay together. Historical publication verifies the original consumed
grant/claim/hash; later grant expiry cannot cause another consumption or task.
Schema51 adds an immutable unique grant association and excludes that source
progress from restored authority. Provider lifecycle/session, negative-decision,
complete child capture and positive restored work remain pending. A retained acceptance is not a complete
execution, stopping or external-effect ledger.


First capability-worker launch now reserves its original job, attempt, session and
result identities in independent custody before source mutation. The safe plan
binds exact task/input/handler/policy/limit facts and original deadlines. The source
repeats ordinary admission and atomically commits job/session issuance, task state,
queue transfer and immutable relay. Signed terminal publication precedes channel
authority or process execution. Task/owner reads and dependent channel/continuation
guards authenticate that publication. Tokens and authentication verifiers are not
journal data.

Publication retry never creates a token, job or process. Restart revokes old
sessions independently, retains unknown execution and held running/return capacity,
and can publish the original claim as historical evidence. It cannot infer that a
missing process never ran or release capacity from absence. Schema52 excludes
launch progress from restored authority. This initial family does not capture
worker stop/outcome/revocation, other roles or later generations. Captured checkpoint continuation remains unavailable until its owning capture is
implemented. Complete evidence coverage, qualified capture epochs and positive restored work remain
pending.


Installed supervisor session replacement now extends a captured launch through an
exact generation chain. Independent reservation pins the old source CAS and first
next public identity; current channel/live authority checks repeat before the
atomic verifier/generation/immutable-relay transaction. Signed terminal publication
precedes returning the replacement token. The old token is fenced, while the
original job identity, expiry and capacity holds stay fixed. Neither the token nor
its verifier is recovery data.

Custody and replay join each replacement to the original launch and last committed
generation. Source use verifies the full bounded receipt history plus the current
source and latest observed hashes. An older pending or malformed row cannot be
hidden behind a later valid generation. Historical publication can follow actual
source loss/session revocation without reissuing credentials or running a process.
Schema53 excludes these progress rows from restored authority. The separate
bounded completion family below does not complete session coverage.

Installed capability-worker completion now reserves its genuine supervisor stop
observation independently before changing task outcome or releasing running and
return capacity. The plan binds the original launch, latest committed channel,
exact source job/session/task metadata and actual process outcome. The owning SQL
transaction repeats that CAS and atomically revokes the channel, records the stop,
saves permitted result content and retains an immutable publication relay with
the capacity release. Custody receives safe identities and digests, never output
bytes, channel credentials or private outcome reasons.

Completion reads and aggregate capacity reuse require authenticated publication.
Owner cancellation remains a safety operation: its command transaction commits
before its returned TaskView passes the same publication barrier. Exact command
retries also pass that barrier. Historical publication after source loss neither
runs the worker nor releases capacity again. A reservation/CAS failure retains
uncertainty and the original hold; stopping evidence never proves an external
business effect absent. Schema54 excludes stop progress from restored authority.

Installed capability-worker return-to-pending now uses a separate typed return
plan and observation while preserving the existing signed finish format. It binds
the original accepted request, deadline, launch and latest channel to the actual
supervisor stop. Independent reservation precedes SQL; the owning transaction
rechecks source authority, revokes the channel, records stopping, advances expiry
and transfers one running/return hold back to pending only while the task remains
open. An elapsed original deadline releases those holds without creating a new
pending reservation. Signed publication gates acknowledgement and capacity reuse.

A concurrent owner cancellation invalidates the reserved source CAS. The channel
is revoked conservatively and unknown running/return holds remain; no confirmed
stopping or settlement is invented. Historical publication after source loss
uses the same original return intent and neither replays code nor retains a
business result from the discarded execution. Return and finish share a stable
job transaction identity, so they cannot independently finalize the same job.
Schema55 keeps the immutable source progress excluded from restored authority.

Trusted installed reconciliation of an original lost job now has its own typed
plan and observation. It authenticates the historical launch/latest session while
retaining the actual revoked source state and first revocation clock. Independent
intent precedes the repeated source CAS. Stop evidence, conditional pending
transfer, conservative recovery decision and immutable relay commit together;
publication precedes acknowledgement and reuse. Unknown effects are not resolved
by a local supervisor stop, and the decision still waits for further evidence.

After a lost reservation reply, custody returns the original authenticated plan
and receipt. The first observation identities/clock/observer stay historical;
the SQL caller must separately pass its current coordinator fence and exact source
checks. Changed source is denied. Neither retry nor historical publication runs
code or repeats a capacity release. Schema56 keeps this progress excluded from
restored execution authority.

Checkpoint creation now reserves a typed plan before saving validated state. The
plan binds the original launch and current session, handler and validator, input
and action ledger, current policy, original retention bounds and actual storage
charge. State bytes stay in the source payload store; independent custody keeps
only bounded metadata and hashes. The immutable source relay commits with the
checkpoint, and independent publication must finish before acknowledgement.
Schema57 excludes the relay from restored authority. This creation record is
not supervisor stopping evidence and does not authorize checkpoint continuation.
Component checks cover lost replies, actual custody failure, source exits on
both sides of publication, concurrent retries, owner cancellation and expiry of
the independently observed original session deadline. Source loss preserves
unknown execution and the full running/return holds. Checkpoint continuation and
broader recovery qualification remain pending.

Mandatory cleanup of saved checkpoint state is observed separately. After expiry
removes the state, the retention evidence task publishes a commit-only
`worker_checkpoint_state_removed` record under the generic deletion intent, one per
checkpoint. It binds the exact committed creation record, producer, state digest,
original and effective bounds and reclaimed bytes, and attests only the source's
logical SQL removal: never remote erasure, stopping or permission to continue.
Schema58 retains its immutable terminal receipt. Cleanup never waits for custody;
an unpublished removal stays owner-visible as pending, and each checkpoint is
published independently so one failure does not block the others. Restore
verifies the join to the one creation, and the checkpoint projection shortens the
restored `delete_by` to the removal's bound while keeping storage holds held.

Retention can also limit a checkpoint whose state still exists (ticket 61):

- **Shorter bound.** A captured policy decrease is an `original_retention_floor`
  record. The checkpoint projection applies each knowledge floor to every checkpoint
  created before the floor's terminal, and never lengthens a bound. A continuation
  waits until the floor is published. If a bound changes without a reserved floor,
  schema 86 adds one permanent `recovery_checkpoint_bound_gaps` row for that
  checkpoint, and its continuation stays denied. The migration does the same for a
  bound that an earlier schema shortened without a record.
- **Quarantine.** The sweep quarantines a checkpoint whose source evidence is
  missing. The evidence task reserves a `worker_checkpoint_quarantined` intent first,
  then commits the quarantine and its relay together. The record binds the exact
  committed creation, producer, state digest, original bound and reason. Without
  custody the quarantine still commits; its missing relay is the pending gap, and the
  later relay keeps `capture_gap`. Restore verifies the one creation and adds only
  the quarantine row.

Other stopping/revocation paths, checkpoint continuation and
other roles/generations still need their own capture. Full source coverage,
qualified epoch activation/latest-state replay and live reconciled restored work remain
pending. These component records do not enable fresh work after restore.

The operator SDK now captures a fenced control baseline with
`recovery_baseline.capture_fenced_baseline`. It takes separate protected cluster
operator and read-only exporter profiles, an independently read checkpoint and
a private output directory. The operator connection must use a maintenance
database on the same cluster; the SDK verifies the actual exporter backend and
source authority before disabling source connections. Existing connections are
terminated, prepared transactions cause rejection, and the snapshot starts only
after this fence. The source remains offline on success or failure. This is not
evidence that physical workers or external effects stopped.

Registration uses the custodian's protected operator configuration, not a runtime
RPC or backup signing key. Provision a separate mode0700 baselineDirectory with
an explicit positive baselineBytes budget. Copy the captured mode0600 file there
as `<fileSha256>.baseline.jsonl`; register its exact fileSha256, fileBytes and
manifest in the authority's baseline field and increase registryRevision. The
first registration must match the retained head exactly. Existing registered
baselines cannot be removed or replaced in the same epoch. Quiescence and
protected registration belong to the operator; head mismatches fail closed.

`restore_baseline.fetch_current_baseline` obtains a fresh challenged checkpoint,
requires an active reader with all eight scopes, fetches authenticated bounded
ranges and validates the entire control artifact before publishing a private
local copy. Private configuration/work bodies are excluded. Partial downloads
are not accepted. The original database and capture file are not needed after
independent registration.

A planned stop can also move the source to the next capture epoch. Stop the agent after
its last relay is published. Then run these commands as the Unix user of the registered
restore reader, and do the custodian and agent steps between them:

```bash
mycelial epoch capture --operator operator.toml --exporter exporter.toml \
  --reader /protected/reader.json --directory /protected/baselines
# Copy the baseline file into the custodian's baseline directory.
mycelial epoch propose --operator operator.toml --database NAME --baseline FILE \
  --reader /protected/reader.json --registry /protected/registry.json --output next
# Install next/registry.json for the custodian and next/reader.json for the reader.
mycelial epoch activate --operator operator.toml --database NAME --baseline FILE \
  --reader /protected/reader.json --profile /protected/producer.json --output profiles
# Install the profiles, then start the agent.
```

`mycelial epoch release` (with the same `--operator`, `--database`, `--baseline` and `--reader`)
lets the source start again without a new epoch. It also ends each earlier proposal: the custodian
accepts a proposal only while no later checkpoint exists. So do not read custody between `propose`
and the installation, or run `propose` again. If a refused proposal is installed, put the earlier
registry back. The command refuses with `epoch_already_open` when the custodian has opened a later
epoch than the profiles of the agent. Continue with `activate` in that case.

If `activate` refuses with `epoch_source_changed`, the source changed after its baseline.
Keep the agent stopped. Run `release --recapture`, then `capture`, `propose` and `activate` again
with the present reader profile and the producer profiles that the agent still has.

Give `activate` each enrolled producer profile. The commands use the operator SDK
`recovery_epoch_operator`, which has one function for each step:

1. `settle_open_intents` reads the fenced source and names the intents that never
   committed. All others stay unresolved. It refuses while a relay is not published.
2. `propose_rollover` returns the next registry revision with the baseline and that
   list. Install it as the custodian operator; the custodian signs the seal of the old
   epoch and the opening of the new one.
3. `activate_source` needs fresh evidence of that opening and every enrolled profile. It
   changes all profile pins in one transaction and then allows connections. Install the
   returned profiles before you start the agent.

The first step also reads the capture gaps. The baseline holds the state of each source
row, so it replaces the missing proof of some gaps. The seal and the opening name that
exact set by count and digest, and `activate_source` removes the set in the same
transaction as the pins. These gaps close:

- accounting gaps, when the goal, allocation, publisher or instance exists;
- action gaps and the action overflow mark. A row whose signed change is missing stays
  denied, but it no longer blocks other actions;
- child work gaps, when the task, attempt or goal work exists. A stop of a child still
  needs a signed record that agrees with the live row;
- shortened checkpoint bounds, when the checkpoint exists;
- the marks for first records, consent, file staging and the file floor. The mark for
  first records stays while a content removal has no record;
- the mark for missing storage records. The baseline holds the totals;
- a member that was blocked without a record. The member stays blocked, and only a new live
  check with its own signed record permits it again;
- a policy or limits revocation without a record. It stays revoked. The owner activates a
  definition again with the revision that the slot shows.

The gap of a lost worker or decision job closes too, but its hold stays until a signed stop with evidence of the supervisor. The gap of a stop receipt closes. The gap of an expired event closes after the running agent has signed the missed expiry, which also releases the queue place. Gaps of expired events without that record stay open for now, and so does each gap with no source row. A closed gap releases no capacity, confirms no stop and refunds no usage.
Steps 1 and 3 also compare the full safe control state with the baseline. They refuse
with `epoch_source_changed` when the source ran after its baseline. A sign-in proof whose
time ended after the baseline is no change.

The operator role must be a superuser of the dedicated cluster. Each step leaves the
source fenced when it fails.

The custodian remembers each epoch that it opened (`openedEpoch` in `registry-floor.json`). It
refuses to start when the files of such an epoch are missing, so lost files can never look like
a new epoch. Restore the files; do not edit the floor. A stop between the durable write of a seal
or an opening and its anchor is finished at the next start, also when the opening file is still
empty. A partly written opening is refused, and the operator must examine it. Upgrade the custodian first, and do not go back to
an older version, because that version refuses the new field.

### Archive of closed epochs

A custodian holds the records of the present epoch in memory, at most 100,000 for all its
streams. Without an archive, the records of the closed epochs count too, and each start reads
and checks all of them. With an archive, a closed epoch moves to a separate directory after the
signed opening of the next epoch.

1. Make a private directory (mode 0700) for the user of the custodian. It must not be inside
   the directories of the segments, the anchors or the baselines.
2. Stop the custodian. Add `archiveDirectory` and `archiveBytes` to its settings, then start it.

At this start, the custodian also moves the epochs that are already closed. The first start of a
large custodian takes some minutes. Later starts read only the present epoch and the hashes of
the archive.

- For each epoch, the archive holds the unchanged segments and one index file, all read-only. A
  signed manifest in the anchor directory (`<stream>.<epoch>.archive.json`) names their hashes.
- The custodian removes the live segments only after it has read the copy again. A stop at any
  step is safe: the next start continues.
- If a file of the archive or its manifest is missing or changed, the custodian does not start.
  Restore the file from your copy of the disk. Do not edit it.
- Do not remove `archiveDirectory` from the settings after the first move.
- If the archive has no space, or a disk error stops the copy, the custodian writes
  `journal_archive_deferred` to its error output. The epoch stays live and work continues. Make
  space or increase `archiveBytes`, then start the custodian again.
- No command deletes an archived epoch.

An open intent of a closed epoch stays in memory until its end, and it keeps its place in the
live limit. An older version of the custodian cannot read an archive, so do not go back after the
first move.

A restore and a planned stop read the complete history of the agent, also the archived epochs.
They accept at most 300,000 records and 512 MiB. The computer that does this work needs about
3 GiB of free memory for a history of this size. The custodian refuses a record that makes the
history of one agent longer, because a restore could not read it again.

### Covered scopes

A new epoch can cover a scope. Then each later change of that scope has a signed record,
or an open intent, up to the signed head. The first step finds the covered scopes, and
the seal and the opening name them with the baseline's state root. A scope is covered
only when:

- the source has a schema that the capture matrices describe;
- each producer of the scope is enrolled;
- no gap of the scope stays open after the step that closes gaps.

A checkpoint lists these scopes in `coverageScopes`, with the `stateRoot` of the baseline
that opened the epoch. `propose` prints them as `coveredScopes`.

The running agent looks for a new gap each 10 seconds. It reports the gap to custody,
also after an outage, and custody signs a `coverage_lost` record. The scope is then
uncovered until the next planned stop. A report can only remove a claim.

There are two limits. The agent cannot report a gap that occurs just before the source is
lost, so a restore must still check the live state. The `deletion` scope first needs one recorded
change of the retention periods by the operator, and a removal without a record ends it for good.

Coverage enables no restored work. Live reconciliation still gates it.

### Live checks

After a projection, the operator can compare the restored members with the live network:
`restore_reconciliation.reconcile_memberships(settings, client)`. Make the `NetworkClient`
from a separate live identity with the scope `network:membership:verify`, for example a
network administrator's session. The restore reader, the writer and the service roles do
not get this credential.

The check asks about the restored agent itself and each member that it observed. It
stores one result for each:

- `confirmed`: the network approves the member now, and its revision is not older than the
  restored one;
- `contradicted`: the member is unknown or not approved, the network is older than the
  restored facts, or the source had denied this exact revision;
- `unavailable`: there was no valid answer. This also replaces an earlier `confirmed`.

`reconcile_worker_stops(settings, connection)` asks the restricted worker launcher about
each restored job without a recorded stop. Give it an observer certificate of the
launcher. `confirmed` needs direct evidence that the worker stopped or never started.
`contradicted` means that the worker runs now. A job that the launcher does not know stays
`unavailable`, because a missing job does not prove a stop. No result releases capacity.

`reconcile_children(settings, peers)` asks each named peer about the restored requests
that can still hold a reservation. It uses the original request and task identities, and it
sends no message, stop or second request. `confirmed` means that the peer never accepted
the request, or that the task, its children and its outside effects ended. An unknown
effect keeps the reservation held.

`reconcile_allocations(settings, peers)` is for a restored owner of root goals. It asks the
provider of each held unit about the original request, which that owner may read. The
accepted terms must name the same unit, request and time limits. The query does not use the
live `reconcile` operation, because that one records a new observation. No answer releases
a unit. A unit that this agent holds for its own task has no live peer, so it stays
`unavailable`.

`reconcile_effects(settings, queries)` asks about each sent action with an unknown outside
effect. The operator installs one read-only query for each adapter, with the original
destination and account. A query looks up the original action and never sends it again.
It must answer `unknown` when the destination cannot give a final answer; an HTTP success
or "not found" alone is not evidence. Answers that disagree are `contradicted`. The
backup does not hold the adapter of an action, so a query returns nothing for an action
that is not its own.

`reconcile_configuration_copies(settings, owners)` is for a restored network. It asks each
original owner whether the network may still hold its configuration copy, with the
identity of the registered network service. `confirmed` needs the same owner, recipient
and original clocks, and an active copy that is not expired. The query makes no copy
claim: a new publication still needs a fresh permission.

`inspect_live_observations` reads the results with the restore reader. Each result has its
source, the time and, for a member, the live revision. A new projection makes the earlier
results invisible. The results are evidence only and enable no restored work.
One run asks about at most 4,096 open items. Finished items do not count.


The operator SDK `restore_replay.read_recovery_snapshot(profile, directory)`
joins this registered baseline to a later freshly challenged journal checkpoint.
It accepts optional previously accepted head sequence/hash and checkpoint-revision
floors. The verified history must contain both the baseline's exact cut and the
checkpoint used to fetch its bytes; a later checkpoint cannot replace either
with a shorter prefix, fork, different stream/epoch or different baseline.

The returned `RecoverySnapshot` retains the full verified journal, its suffix
after the baseline, intents pending at the baseline and intents still pending at
the later head. Keeping both pending sets matters: a real source transaction may
commit before baseline capture but publish its independent terminal afterward.
An unrelated unresolved intent must remain unknown. A suffix alone cannot
recover that context. Acquisition uses bounded SDK reads and holds no database
transaction. These are authenticated replay inputs; quarantine state projection,
complete owning capture and current live reconciliation are still required
before any restored operation can run.


`restore_projection.apply_restore_snapshot(settings, journal_profile=profile,
directory=staging)` materializes these inputs into separate passive projection
tables in an existing marker-bound quarantine target. The authenticated archive
rows remain unchanged. Local credential invalidation is durable before custody
acquisition; accepted-prefix checks serialize publication. Baseline records,
projection root and provenance publish in one target transaction. A failure
preserves the previous projection. The root uses a projection-specific hash
domain and is not the custodian's missing latest-state root.

The current projector replays coordinator fencing, irreversible identity
denials, retained-content obligations, revision-scoped original retention floors
and observed local removal proofs. An exact coordinator generation/holder already present at the baseline
means its source SQL preceded capture and only its independent terminal followed;
that delta is not applied twice. Identity revocations form an additive union of
exact `(issuer, kind, reference)` keys. An existing baseline row keeps its original
known `recorded_at`, including when the matching terminal follows the baseline.
A denial known only from the current capsule uses `recorded_at: null`: that
capsule carries no original SQL timestamp, and a local observation clock must
not be substituted. Exact retries cannot erase, duplicate or refresh a denial. A conflicting
generation rejects projection. Saved coordinator leases and worker sessions are
revoked locally using the same sanitizer as effective archive inspection; job
state, reservations and uncertain outcomes are not released. Other terminal
types remain retained in the verified journal and are counted as
`deferredTransitions`. `projectionComplete` remains false and all eight evidence
scopes remain missing, including when that count is zero.

`restore_projection_status(settings)` and
`inspect_restore_projection(settings, family, limit=25, cursor=None)` need only
the separate target reader credentials. They require no archive/decryption key,
source connection or custody access. Pages carry `projectionRoot`; cursors bind
to that root and a different root is rejected. Each page joins its records and
root in one PostgreSQL statement snapshot. `matchesAcceptedJournalHead` compares
the projection to locally accepted evidence; it does not establish complete
source capture or current live authority. Remaining terminal projection, qualified
capture epochs/coverage and live reconciliation are required before safe work
can leave quarantine.


Materialized projection output is independently limited to100,000 records,
128MiB of canonical frames and1MiB per frame. Adding journal-derived identities
cannot exceed these limits by relying only on the separate baseline/input caps;
an excess aborts the replacement and leaves prior rows/root intact. A real later
denial can change the projection root. If publication fails at SQL COMMIT, status
retains the old projection and reports `matchesAcceptedJournalHead: false` once
newer evidence is accepted. Successful retry publishes the new root; an old valid
cursor is then rejected. This local head match still grants no source coverage
or execution authority.


Retention replay preserves `collected_at`, metadata digests and frozen ancestry;
`retained_contents.delete_by` may only become earlier. A post-baseline original
floor is applied only when its coverage includes the matching committed original
collection revision. Later policy increases cannot renew that ceiling. Every
known ancestor's local ceiling also constrains descendants. Unknown collection
revisions and unsupported post-baseline ledgers remain deferred; conflicting metadata
or missing required ancestry rejects publication and preserves the previous view.
Preparation validates the bounded baseline/history before target SQL locks and
has its own300-second guard.

A `retention_removals` addition requires an independently committed observation
whose content, obligation-binding hash and deadline agree with a committed
obligation. Missing restored bytes and expiry alone create no completion row.
These rows describe observed source-local removal, not remote erasure or freed
target capacity. `storage_usage` remains conservatively held pending current
accounting reconciliation. The real fixture verifies shorter bounds before any
completion proof, observed proof after source cleanup, no renewal on policy
increase, and no partial proof or quota change escaping a failed replacement.

Confirmed inline original and derived creations can add `origin_contents` and
`retained_contents` controls when their first intent follows the registered
baseline cut. A terminal after the cut with an older intent is insufficient to
recreate a missing row: its SQL might already have preceded the baseline.
Reconstruction checks the baseline owner, rejects duplicate/colliding first
creations, preserves the first effective deadline and applies known restrictive
history and flat ancestry. Initial revision and consent describe historical
creation only. A later captured denial closes it, and a later grant changes only the
revision. Current storage accounting also requires reconciliation.
Neither payloads nor fresh authority are restored.
Unterminated plans remain pending and create no control rows. A derived item's
own eligible original-family floor remains deferred.

Restore validates task-derivation intents and terminals, joins their explicit
parents and checks phase exclusivity, but never reconstructs those rows. Their
task parent is uncaptured. A committed task-derivation obligation for content
absent from the baseline is counted in `deferredTransitions`. It still shortens a
matching baseline row.

Confirmed first file plans also reconstruct origin and retention controls.
Post-baseline completions add historical artifact availability, size, content
digest, binding and the full byte reservation. Local storage locators and staging
or current artifact SQL deadlines omitted from signed evidence are `null` under
the frozen nullable control DTO; they are never regenerated. Known baseline file
controls keep their original fields, including an already committed source whose
terminal arrives after the baseline. Missing file bytes stay unavailable, and
pending completions supply no confirmed row or inferred rollback. Latest storage,
stream and artifact lifecycle accounting still require complete reconciliation.

Captured inline derivation can use a completed local original file as a parent.
It checks authenticated metadata and current lifetime through the existing
description boundary; it never treats a file as inline bytes. Source, custody
and restore bind the original owner/classification, producer and exact first
parent facts. An earlier committed file completion is required. The current
original-inline floor contract does not certify a file family's own floor;
such floors remain deferred while descendants inherit known ancestor bounds.

Network membership replay joins confirmed changes to an exact baseline control
record. It verifies owner/principal/network identity, redundant row fields,
canonical record hashes and a contiguous revision/state/clock chain. A baseline
already containing the observed SQL after-state anchors that transition without
applying it twice; later confirmed transitions advance the passive record. The
source contract's control-record byte length is preserved/recomputed without
refunding aggregate storage usage. Missing enrollment rows leave their changes
deferred. A pending terminal never supplies its proposed outcome. Restored
`approved` is historical state and grants no current membership or dispatch
permission. Command/event reconstruction, local conflict/blocked floors, complete
capture coverage and fresh live verification remain required.

New root allocation issuance retains a recoverable plan variant containing its
exact closed `AllocationBinding` and only the frozen catalogue's named numeric
inherited limits. Contract names/versions obey the control identity byte/NUL
bounds; descriptive limits metadata and configuration bodies are excluded. These
facts are independently pinned with the first intent and rechecked under the
owning SQL CAS. For this variant, the source stores `issuedAt` as the goal's
logical `updatedAt` value; this is the chosen transition clock, not a PostgreSQL
commit-time observation. Original expiry, one-unit charge and held reservation
semantics are unchanged.

Legacy plan/capsule types keep their canonical signed shape. Exact retry returns
the retained first variant rather than upgrading or replacing historical facts.
An old record does not retrospectively gain omitted reconstruction metadata.
Upgrade custody/readers before enabling new producers: an older parser rejects
the new variant before the source may mutate allocation/accounting SQL. The
variant supplies replay inputs; allocation projection, complete source coverage
and live reconciliation are still required before restored work can resume.

Allocation projection joins complete retained recoverable first-issuance facts to
confirmed claim/closure/observation/task-settlement deltas and a matching baseline
revision. First bindings, issue/expiry clocks and charged units remain fixed.
Goal usage advances through exact counter/revision CAS steps and never refunds a
spent unit. An observed expiry closure or authenticated negative provider
observation may close its reservation; absence, elapsed time alone and unknown
stopping/effects cannot. New recoverable claims retain the frozen catalogue's
named numeric controls in their independently signed first plan. Source SQL
repeats those facts alongside its full-profile hash and revision CAS; projection
uses the confirmed numeric values. Descriptive profile metadata remains excluded.
Legacy claims whose full inherited-limit hash is unchanged can reuse the first
numeric controls. Legacy changed-limit claims, missing creation facts and
unjoinable goal histories remain incomplete. Such input rejects the entire
replacement before target SQL
with `restore_allocation_replay_incomplete`, preserving any earlier known usage,
held records and root. Accepted evidence can still advance independently;
`matchesAcceptedJournalHead: false` exposes the older view.

Projected counters describe confirmed history. They are not an admission permit
or a complete remaining balance when intents or other accounting are missing.
`inspect_restore_uncertainty(settings, limit=25, cursor=None)` reads retained
pending-intent tombstones using only target reader credentials. It returns the
proposed IDs/deltas inside their original signed intent with `sourceOutcome:
unknown`; neither commit nor rollback is inferred. A single PostgreSQL statement
binds each page to the accepted head, anti-joins known terminal transactions and
limits response size. Cursors bind to that accepted head and reject a later
prefix. Pending evidence survives failed projection replacement and remains
inspectable without custody, source, writer or archive-decryption credentials.
Full capture coverage and live reconciliation remain required before work resumes.

Broker action replay preserves confirmed claims and atomic approval consumption.
It joins immutable IDs/digests and full retained receipt-parent links to the
baseline. SQL already present at the baseline with a delayed terminal applies
once. Later first intents can add omitted action controls; an older intent with
a late terminal cannot resurrect a row absent from the baseline. Claimed time is
kept when known and remains `null` when omitted from signed evidence. The earlier
action-creation clock never substitutes for dispatch time.

Granted baseline approvals validate the signed before and reconstructed after
hashes; already consumed baseline approvals validate the signed after hash.
When proposal/grant history is absent, a confirmed consumption
still produces spent control state. Known binding/creation metadata is preserved;
unknown binding, grantor and original creation/expiry fields stay `null`. The
capsule's effective approval ceiling is not a reconstructed original grant
expiry. No grant is renewed or made reusable. Contradictions or unjoinable
required history reject replacement before target SQL and preserve the earlier
view; accepted evidence remains durable separately.

Observed receipts reconstruct their exact safe source metadata and verify its
digest. Parent claim hash, producer/key and commit-before-observation ordering
must match. HTTP success retains `effectState: unknown` and uncertain action
state; it does not prove an external effect. Original claim and result digests
survive without action bodies or response values. Pending intents stay unknown,
and source loss or recovery never resends an operation. Complete action/approval
capture, authoritative effect reconciliation and current live authority checks
remain required before restored work can resume.

Confirmed checkpoint creations also reconstruct historical validated metadata:
the exact safe checkpoint record and its task/job/input/ledger/validator/source
bindings. No saved state bytes are restored. Known baseline consumption and
stricter or unknown deadlines remain unchanged. An omitted row requires a first
intent after the baseline cut; older missing controls cannot be resurrected by a
late terminal. SQL already present in the baseline is never charged twice.

Each genuinely new checkpoint keeps its control and saved-state byte charge.
The storage hold also preserves the maximum source aggregate observed for new
checkpoints, without refunding lost payloads. This conservative hold does not
establish a complete latest ledger or available capacity. Checkpoint validation
does not prove worker stopping, release running reservations, or permit
continuation. A signed stop closes its job, and restored work remains disabled.

New first-launch journal plans also retain the frozen safe task before-state.
Their terminals bind the corresponding safe task/job/session records and actual
capacity revision transfer. Private inputs/validation records/configuration
bodies and the session token/verifier are excluded. Strict custody and readers
must be upgraded before producers emit these fields. Existing first plans and
signed historical bytes remain unchanged on retry; missing legacy facts are
never fabricated. Deferred delivery-envelope hashes remain distinct from worker
input-value hashes.

Passive replay can join these confirmed launches to exact baseline task,
request-reservation and capacity state. It keeps running/return reservations and
the original job identity, while revoking every restored session. The newest signed
row or counter is used when an earlier one is missing. Two different signed facts for
one row refuse replacement and preserve the previous view.
Worker and checkpoint storage holds compose unique new charges before applying
aggregate floors. These controls are historical evidence, not permission to
execute or proof of remaining capacity. Complete capture/ledgers and current live
reconciliation remain required.

## New work after a restore

A restored target is read-only for ever. To do new work, build a new database (the successor) for the same
agent. It gets the finished work and all usage. Unfinished work stays in quarantine, and its
identities can never start again. The network service cannot do these steps.

Run the commands as the operator, on the new computer. First create and migrate an empty database, and
make a new key and a new profile for each producer of the lost agent. In the registry, the producer
of the service needs every scope that it writes.

```bash
mycelial restore prepare --config restore.toml --operator operator.toml \
  --service service.toml --reader /protected/reader.json
mycelial epoch capture --operator operator.toml --exporter exporter.toml \
  --reader /protected/reader.json --directory /protected/baselines
# Copy the baseline file into the custodian's baseline directory.
mycelial restore link --operator operator.toml --database NAME --baseline FILE \
  --reader /protected/reader.json --registry /protected/registry.json --keys keys.json \
  --journal-profile new/producer.json --confirm-restore-id ID --output next
# Install next/registry.json and next/reader.json. This step has no way back.
mycelial restore activate --operator operator.toml --database NAME --baseline FILE \
  --reader /protected/reader.json --registry next/registry.json \
  --journal-profile new/producer.json --runtime-role ROLE --output profiles
# Install the profiles and report the disk of the new computer. Then enable the owner:
# the agent does not start while no principal is enabled.
mycelial restore principal --operator operator.toml --database NAME --principal-id ID \
  --credentials-replaced
# Start the agent. Then open the classes.
mycelial restore status --operator operator.toml --database NAME
mycelial restore enable --operator operator.toml --service service.toml \
  --class configure --revision 0 --hours 24
```

Give `link` and `activate` the same profile options. Add `--accounting-profile`,
`--action-profile`, `--authority-profile`, `--retention-operator-profile` and
`--revocation-operator-profile` when these producers have their own profiles. The class
`configure` needs both operator profiles, because it needs the scopes `deletion` and
`revocation`. `keys.json` names each replaced key:

```json
{"version": 1, "keys": [{"oldKeyId": "producer-1", "keyId": "producer-2",
  "publicKey": "BASE64", "uid": 10001}]}
```

`link` revokes the old keys. A copy of the lost computer can then write nothing. If `link` answers
`successor_head_changed`, custody has a later record: project again and fill a new, empty database.
Do not read custody between `link` and the installation of the registry. Give each person and each
client a new secret at the identity provider, and give the service a new certificate, because the lost
computer can still have the old ones.

All work is closed at the start. Open each class in this order, with the revision that
`status` shows:

| Class | It permits | It also needs |
| --- | --- | --- |
| `configure` | definitions and activations | an owner that can sign in |
| `goals` | new goals, approvals and files | a policy that the owner activated after the restore, and new limits when the lost agent had its own |
| `external` | actions outside the agent | `goals` |
| `execute` | worker jobs | `goals`, and the launcher when there is one |
| `exchange` | events, messages and files with other agents | `goals`, and an approved membership |
| `disclose` | to send content to other agents | `exchange` |
| `delegate` | to give work to other agents | `disclose` and `execute` |

The bodies of old definitions are not in a backup. Thus the owner registers each policy, limits
profile and handler again under a new version, and activates it over the present revision.
`status` shows this revision for the policy and the limits (`activationRevisions`).

`--credentials-replaced` confirms that the principal has a new secret at its identity provider. The
command cannot examine this. Do not give the option before the secret is new. `prepare` shows in
`enabledBeforeLoss` which principals could sign in before the loss.

A task that was running on the lost computer keeps its place in the capacity, because no proof shows
that it stopped. No command frees this place. When too few places are left, the owner gives new limits
with a higher `runningTaskLimit`.

After a second loss, repeat all steps. The baseline is then the one that opened the epoch of the
rebuilt agent. Work that ended after that baseline has no proof for each of its rows, so it stays
in quarantine. All work of one goal stays together: finished work of the same goal stays there too.
Its identities are never used again.

A class closes at its end time (24 hours by default, 720 hours at most). `restore disable` closes it
earlier and needs no proof. It also closes each class that needs the closed one. It waits
10 seconds at most for work that already passed the check. If it answers `storage_unavailable`, the
class is still open: repeat the command. The running
agent repeats the checks each 15 seconds. It closes a class when an answer contradicts it, or
when there is no answer for 60 seconds. It never opens one. When a class is closed, the agent still permits to
read, stop, deny and delete.
