# D9–D13 and D16 implementation plan

This plan implements the frozen matrix. It does not expand capture scope.
D9–D13 and D16 are implemented and independently reviewed.
[Final evidence](evidence/41/record-removal.md) records their component verification.

## Closed record catalogue

The first-bound and removal capsules use an enumerated `recordKind`.
The catalogue contains the SQL cleanup kinds from D16.
It also contains `observation` and the distinct first-bound `broker_result` role.
Checkpoint creation and removal retain their existing typed capture.
Broker-result removal stays part of its broker-action removal.

Each record retains a typed local UUID, a hashed fixed record key, its content role,
first collection clock, original and effective bounds, retention revision, and bounded source ceilings.
The capsule retains body and provenance digests. It retains no private values or selectors.
The first plan can pin a maximum body size before a result's bytes exist.
The completion then binds the actual digest, size, and effective deadline.

## Source protocol

1. Validate input and current source authority in a short planning transaction.
2. Persist one bounded immutable first proposal and its source profile binding.
3. Reserve its typed independent intent outside source SQL.
4. Recheck current authority, policy, identity, and source bounds under the owning lock.
5. Commit the body, first clocks, and exact immutable completion in the owning transaction.
6. Publish the terminal outside SQL before acknowledgement or dependent fresh use.

Exact retries use the first proposal and its original IDs and clocks.
Current bounds can shorten. They cannot extend first metadata.
Legacy rows gain no retrospective first intent or new lifetime.
Existing legacy reads retain their existing authority and expiry checks.
Capture receipts add no source, recipient, disclosure, or restored-work permission.

Generated row IDs must be reserved before their owning callback runs.
Callbacks continue to perform only local transactional work.
They must not request custody while holding SQL locks.
Coordinator callbacks need bounded preplanned outbox IDs before processing.
The implementation must preserve their business deduplication identities on retry.

## Owning adapters

| Row | Adapter |
| --- | --- |
| D9 | `PolicyStore.register` prepares configuration identity and first bounds before `CommandLedger.execute`; `ConfigurationRetention.bind/require` join and verify them. |
| D10 | `operator.register_event_source` prepares the fixed source/schema identity through an explicit protected operator journal profile. |
| D11 | Network capability publication prepares local copy bounds after original-owner proof, before receiver SQL. |
| D12 | Command, disclosure, delivery, membership, requester, and coordinator owners prepare their history records before mutation. |
| D13 | Work request/input, worker result, planning, broker, validation, performance, and observation owners prepare their payload bounds. |
| D16 | Existing cleanup functions record minimal actual removal progress atomically. A separate bounded publisher emits the closed removal capsule. |

Profile enrollment stays scoped to the producing family and registered source.
An operator profile must not replace a runtime profile.
Runtime maintenance must not impersonate an operator producer during publication retry.

The source computes content and metadata digests from the immutable encoded values passed to SQL.
A deferred owning constraint must require completion and body mutation in the same transaction.
No generic interceptor parses SQL or replays a callback.
Existing business event timestamps keep their meaning.
The separately planned retention clock can only make a retention deadline earlier.
Current policy guards must also use that earlier first clock after later decreases.

## Safety and recovery

First admission reserves future proof and publication bookkeeping.
Mandatory denial and cleanup do not depend on another custody RPC or new quota.
A preallocated permanent gap reports any missing first-bound evidence during mandatory cleanup.
No cleanup path recreates a first clock from an absent row.
No late observation claims an independently prior intent.

Existing safety routes need a separate failure path for new private acknowledgement/history bodies.
Keep the mandatory control mutation when custody or new capture quota fails.
Suppress new uncaptured private bodies and set the preallocated permanent gap.
Use a savepoint for result and acknowledgement bookkeeping after the control mutation.
Raise the pending-proof response after the denial transaction commits.
Do not return a successful acknowledgement or make an ordinary grant from that gap.
The trusted installed safety route selects this mode. A received body cannot select it.
Do not weaken any existing action, child, session, consent, or membership capture guard.

D13 task-input capture adds an explicit captured-parent subtype.
Historical `parentCaptured=false` wire records keep their existing meaning.
The new subtype must require its discriminator and exact first-bound receipt references.
Custody and restore join those references to the committed task-input bound.
Passive restore keeps fresh work disabled.
Ticket 49 still owns complete epoch linkage and latest-state reconciliation.
Ticket 50 still owns restored-work re-enablement.

## Verification

Each owning adapter needs actual installed normal, custody-failure, SQL/publication interruption,
exact retry, conflicting concurrency, expiry, quota, and source-loss evidence.
Use actual authority and PostgreSQL boundaries. Do not infer capture completeness from passing components.

## Membership denial decision, 2026-11-20

The user selects: **Commit denial; record gap**.
Suspension and removal therefore retain a narrow authenticated control-only CAS during capture failure.
The runtime returns a pending-proof error and stores no new private reason, event, or acknowledgement.
A preallocated monotonic gap permits only legal restrictive membership transitions in SQL.
Approved authority still requires its original membership capture and new first-bound checks.
The gap blocks later fresh record admission until explicit reconciliation work resolves the source.
No generic callback is replayed. Safety acknowledgement SQL uses a separate savepoint.

## Task payload parts for D13

The private task row stores contract/provenance before deferred input arrives.
Use two fixed `task_input` keys: `<taskId>` for metadata and `<taskId>/input` for actual input.
These keys add no record kind or arbitrary selector.
The metadata completion binds the exact contract and initial request provenance.
The input completion binds exact input bytes and the current closed disclosure provenance digest.
An absent optional input binds canonical JSON null.
Deferred input keeps the earlier metadata deadline as a source ceiling.
It receives its own immutable first input proposal before its actual SQL update.
Inline input reuses the accepted request's authenticated input clock.
No current task input clock can replace a previously captured first clock.

The captured-parent subtype requires `parentCaptured=true` without a default.
It names the exact input-part reference, prior intent hash, and actual commit hash.
The input key hash must match `<taskId>/input`.
Custody and restore must join both hashes to the actual first-bound input completion.
The completion's metadata digest must equal the pinned disclosure provenance digest.
Historical false parents remain unchanged and quarantined.
Physical task-row cleanup folds both fixed parts into the same D16 kind.
Missing legacy metadata evidence remains explicit; it never gains a retrospective first plan.

## D13 remaining owner details

Keep custody RPCs outside owning SQL. Use explicit stable IDs and source adapters.
`WorkStore.process` prepares task parts after `reserve_acceptance` pins the actual task ID.
Publish task parts before exposing acceptance or starting workers.
Deferred input prepares its input part after actual original claims, then refreshes those claims before SQL.
The fixed input part pins its complete current closed provenance digest.
Metadata retains the approved contract and initial request provenance separately.
Read and execution guards check both applicable parts.
Mandatory task expiry uses local first clocks without contacting custody or parsing publication receipts.

Worker-result preparation follows the existing independent stop intent.
A failed new result capture suppresses private result bytes and keeps actual stopping control.
The stop capsule still describes the supervisor's actual output observation.
Do not change its output digest merely because output retention fails.
Broker-result capture similarly preserves spent claims and observed effect/control receipts.
It never repeats external effects to obtain missing private bytes.

Planning, broker actions, validation, observations, and performance use their actual stable owner keys.
Transaction-only performance sampling needs explicit preparation outside SQL.
Keep exact retry timestamps in existing authorized retry control before constructing another attempt.
No capture receipt adds policy, source, recipient, or execution authority.
