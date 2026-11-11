# Knowledge, artifacts, validation and retention: Q5

Approved: 2026-11-05. Updated: 2026-11-05.
The [approved package](../../../.scratch/framework/knowledge-and-retention-proposal.md)
defines the full semantics. [Ticket 25 observation runtime](../../toolchain/knowledge.md)
implements owner inspection and installed ingestion/decision seams. Transfer,
validation, deletion and backup services retain their separate implementation
gates. Source evidence never grants authority.

## Record catalogue

All record shapes are in [protocol.schema.json](protocol.schema.json).

| Record | Owning authority and meaning |
| --- | --- |
| `RetentionBinding` | Original-owner retention/classification, first collection time, absolute deletion bound, source references and their corresponding expiry bounds. Set only from authorised local policy and authenticated provenance. |
| `ObservationRecord` | Agent-owned immutable fact evidence metadata, source, validated time assessment, freshness, lineage and content reference. |
| `ObservationContent` | Separate private value/artifact payload associated with one observation; excluded from default control backups. |
| `ArtifactManifest` | Runtime-owned immutable content identity/size/context and revisioned availability state; no caller-selected path or fetch URL. |
| `ArtifactTransfer` | Runtime-owned progress, byte/digest checks, fixed transfer deadline and affected parties; completion is not automatic task execution permission. |
| `ValidationAttempt` | Requester-owned pinned contract/result/criteria/validator identities, bounded attempt timing and separate `ResultValidation` outcome. |
| `ValidationErrorRecord` | Safe classified requester-side error and separately retained evidence; no unrestricted exception traceback. |
| `PerformanceSample` | Observer-owned capability/contract-specific local outcome; deduplicate request/task/validation lineage rather than count retransmission twice. |
| `DeletionReport` | Scoped local cleanup and remote/backup status observation. It cannot prove all copies are erased. |
| `DataProfile` | Versioned configurable data/validator/transfer limits, instantiated in the [reference profile](reference-data-profile.json). |

`sourceRefs[i]` and `sourceDeleteBy[i]` refer to the same source. The receiver
verifies authenticated origin and disclosure authority, not just these dates.
Derived `deleteBy` is no later than any source's expiry or tighter local policy.
Original-owner policy can explicitly authorise an exception; a participant cannot
self-declassify data or assert an extension. Schema validity never establishes
the provenance, authority or truth of a source.
Identical source expiry dates are valid. A derived item's `originalOwnerId`
identifies its creator, while `originRefs` retains the union of upstream original
authorities plus the creator's own origin. The single creator field cannot erase
another source owner's authority or authorise onward disclosure by itself.

## Freshness, contradictions and payload separation

Validated decision freshness ends no later than
`min(observedAt, receivedAt) + factTypeFreshness`, clamped to content deletion.
The default is 300 seconds. Time-invalid/untrusted reports cannot become eligible
decision facts without approved verification. A peer's source assurance remains a
claim until the local trusted fact type/check establishes its allowed use.
Repeated receipt cannot refresh an old observation.

Keep contradictory observations with their source/context and supersession links.
Only an explicit source-precedence rule or new trusted evidence can resolve the
decision view; otherwise mark ambiguous and block dependent work. Never resolve
policy or identity authority from this observation view. Delete value content at
expiry; preserve only permitted minimal control metadata separately.

Observation content, event payloads, decision metadata, result bytes, validator
evidence, custom error details and input values live in excluded payload tables
or artifact storage. Control records refer to them by opaque IDs. A joined API
view is not the backup export boundary. Schema/hash identity does not make a
payload safe to copy into logs or ordinary metadata backups.

## Artifact state and disclosure

| Transition | Required conditions |
| --- | --- |
| new → reserved | Authorised manifest, permitted content type/size, reserved local quota, fixed expiry. |
| reserved → receiving | Authenticated permitted sender, live memberships and exact task/context relationship. |
| receiving → available | Exact declared length and SHA-256, valid authority/retention, durable file plus manifest. |
| reserved/receiving → expired | Relevant deadline/retention reached; access denied and partial content cleaned. |
| available → expired | Retention reached; reads and fresh use denied immediately, affected jobs stopped safely. |
| expired → deleted | Local cleanup observed, with separate backup/remote report. |

Failures can retain a bounded inaccessible partial object until cleanup; never
expose it as available. The storage journal links temporary/final objects and
manifest commit. Crash before commit cannot acknowledge durable input. Existing
IDs with changed digest/size are conflicts. Reserve declared quota and account
actual bytes, temporary storage and concurrent writers atomically.

Use TLS/DPoP and current membership/policy per protected exchange. Workers obtain
only their own staged input or broker-approved bytes. A fresh recipient needs
original-owner disclosure permission. A receiver never receives an engine socket,
host path or arbitrary-fetch permission through an artifact reference. Parsing
and extraction occur only in approved restricted handlers, not the control API.
Transferred checksums establish content consistency, not honest origin.

## Validation and selection

`ValidationAttempt` binds the exact result digest, contract, criteria/evidence
snapshot and approved validator. A passed/failed outcome must identify that
validator agent/check. A validator error remains `unverified` with a safe error
record. A schema failure blocks downstream use independently of application
validation. Missing or expired evidence does not become a rejection or success.

Default attempt time is two seconds in the Q4 decision-worker pool; permit at
most one additional local attempt for transient execution error. Required checks
must finish before authority/evidence expiry. A genuine rejection is not blindly
rerun until success. Changing criteria cannot rewrite a pinned dependent-step
requirement. Every permitted fresh execution/remote refresh still uses ordinary
request units, original deadlines and retry-safety rules.

Default selection rotates over the stable sorted eligible agent-ID set using a
durable per-capability-selection cursor. Take the next ID after the last used ID,
wrapping at the end; membership changes preserve that comparison rather than
resetting all preference to one candidate. Candidate fallback remains bounded.
Optional owner-approved rankers receive only permitted local samples and cannot
change eligibility or override security. Show sample counts and unknown/attributed
outcomes; no scalar shared trust score is introduced.

## Retention, deletion and restore

Reference content lifetimes are 24 hours for inputs/decision metadata and seven
days for result/knowledge content, always clamped to earlier source bounds.
Settled metadata/performance lasts 30 days by default. Keep necessary minimal
live safety/accounting tombstones while they prevent unsafe replay, allowance
reset or premature release of unknown work. Such markers contain no raw payload.
Data expiry cannot silently make a task safe to retry or return free capacity.
Before admission/disclosure, the original owner's policy must permit the protocol's
separate minimal control-retention terms, including necessary IDs/digests while
obligations remain unresolved. If those terms conflict with the owner's limits,
refuse the work/transfer; do not invent a retention exception after acceptance.

At expiry block reads/use immediately, request affected safe stopping, record
cleanup progress and retry failures with owner notification. Deletion reports
separate access-blocked, local removal, backup copies and remote unconfirmed
states. Remote reports remain assertions, not independently proved erasure.
Retained results may be read for expired tasks under current authorisation;
deleted content returns an expired-content response without erasing task history.

Default encrypted backups include control state only for seven days. Payload
backup/snapshot/WAL policies require explicit original-owner permission and an
expiry-compatible deletion/restore mechanism. Before restore enables dispatch,
apply current time, live identities/membership, revocations, deletion markers and
ledger reconciliation. If a backup lacks later consumption/allocations, freeze
affected authority until reconciled or explicitly retired. Never infer unused
allowance from absent records. Missing content blocks its consumers.

## Evidence boundary

[data-examples.json](data-examples.json) and [verify_data.py](verify_data.py)
check shapes, deadline/lineage relationships, digest/size consistency, validator
classification, defaults and declared transfer/restore guards. Actual encrypted
storage, race-safe quota, streaming limits, safe deletion and backups require
implementation and fault tests under Q6/Q7. No document fixture proves those
properties or tests a malicious external host.
