# D9–D13 and D16 implementation plan

This plan implements the frozen matrix. It does not expand capture scope.
D9, D10, and D11 are implemented and independently reviewed. D12, D13, and D16 remain unfinished.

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
