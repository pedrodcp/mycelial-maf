# Q5 approved design: knowledge, artifacts, validation and retention

Review: Approved on 2026-11-05. Closed at the design level.
Updated: 2026-11-05

Q1–Q4 are [approved at the design level](../../docs/contracts/v1/README.md).
This package covers the remaining knowledge/data choices under the
[product specification](spec.md). Dataset profiling remains one reference flow;
the records and rules also serve other developer-defined capabilities and goals.

## Decision package

| Choice | Recommendation | Cost or consequence |
| --- | --- | --- |
| K1: Knowledge | Store typed observations with provenance, observation/receipt dates, freshness, retention and lineage. Preserve contradictory evidence. | An observation is not authoritative truth; stale/conflicting evidence can block a decision and trigger a permitted refresh. |
| K2: Artifacts | PostgreSQL stores records/metadata; private agent-owned volumes store larger byte content behind authenticated streaming APIs. | Adds a storage abstraction/volume but keeps large payloads outside control messages and avoids arbitrary remote-URL fetching. |
| K3: Validation | Requester-approved bounded validators, recording schema validity, application outcome and validator errors separately. | A crash/timeout means unverified, not incorrect; required validation must pass before dependent work. |
| K4: Performance evidence | Local capability/contract-specific observations and optional replaceable ranking. Default selection rotates among eligible candidates. | No shared trust score; compliant decline/cancellation and unverified completion are not automatically provider failures. |
| K5: Retention and deletion | Independent short content lifetimes, inherited earlier expiry for shared/derived data, separate minimal control history and explicit deletion reports. | Expired essential content can stop work. A malicious external host cannot be forced to delete or honestly attest deletion. |
| K6: Backups | Encrypted control-record backups by default; payload/value backups require explicit owner policy and a retention-compatible design. | Disk-loss recovery may restore records without input/result/knowledge content; report missing content and block affected work. |

## Knowledge and provenance

Each immutable observation records an ID, agent/owner, registered fact type and
schema version, subject/context key, value or artifact reference, authenticated
source, observation and receipt times, fresh-until and delete-by dates, optional
superseded-observation reference, and input/evidence lineage. Correcting evidence
creates a new record; it does not rewrite who originally reported what. Optional
materialised views/indexes are rebuildable and do not become the source of truth.

Sources include local approved checks, authenticated peer reports and trusted
external adapters. Record peer claims as claims. A fresh timestamp, successful
schema validation, model-generated summary or high performance record cannot
promote a report into authentication, permission or authoritative external state.
Application fact types define which sources/checks are acceptable for decisions.

The initial freshness default for decision observations is five minutes, overridable
per fact type. Use validated observation time and receipt time conservatively;
receiving an old report again does not refresh its age. Invalid/future source
timestamps remain flagged and cannot become current trusted facts. Observations
can remain historical after freshness expires but cannot satisfy a step requiring
current evidence. Retention expiry is a separate hard availability limit.

Conflicting current facts for the same subject/context are retained with source
and time. An explicitly owner-approved source-precedence rule may resolve the
decision view. Otherwise mark it ambiguous, block dependent work, and request
fresh evidence under current permissions/budgets. No implicit last-write-wins,
majority vote or model guess. Reference external reservations/versions where the
application requires them; the framework does not replace the external system's
own concurrency/consistency checks.

## Artifact transfer and storage

Extend the approved `ArtifactRef` through an authoritative manifest containing
owner/original-source references, size, SHA-256, declared media type, classification,
task/goal context, provenance, availability/retention state and expiry. An ID or
digest alone grants no access or authenticity. The [record schemas](../../docs/contracts/v1/knowledge-and-retention.md) define the manifest; existing Q1 references need not become filesystem paths or arbitrary URLs.

The owner runtime maps opaque artifact IDs to its private storage. Peers cannot
supply paths, mounts or remote URLs to fetch. Default content is opaque bytes;
only approved bounded handlers parse supported formats. No automatic archive
extraction, executable content launch or loading of received Python/serialized
objects. Filenames and media types are untrusted labels, not authority.

Use authenticated TLS streaming endpoints with the Q3 identity/proof profile and
current task, membership and disclosure checks. Sending data to a new delegated
recipient needs original-owner authority; accepting work or possessing an artifact
reference does not grant onward transfer. Do not issue public download links or
long-lived bearer URLs. Local worker access remains job-scoped.

Reserve declared quota before upload, bound actual bytes and transfer time, write
to an inaccessible temporary object, and expose only after length/digest checks
and durable manifest commit. A mismatch rejects the object. Restart reconciles
partial writes; abandoned objects are deleted. Duplicated artifact-ID uploads must
match the original manifest/content rather than silently replace it. Quota and
disk-full errors do not acknowledge successful input delivery. Large transfers
use their own bounded pool, preserving Q4 control-processing capacity.

Start with whole-object transfers; interrupted transfers may retry the same
object within bounds rather than introducing a resumable-upload protocol now.
Receive and parse untrusted content in the Q2 restricted execution boundary;
malware/prompt content cannot change policy, tools, credentials or executable code.
Physical encrypted storage, volume permissions, crash consistency and exact
streaming implementation are Q6; hostile payload/limit tests are Q7.

## Validation records and recovery

The requesting owner activates exact validator versions and criteria before
dependent work. Each validation attempt records result/task/contract identity,
result fingerprint, validator identity/version, criteria/evidence snapshot,
start/finish times and safe outcome/error code. Evidence/error content has the
same access/retention constraints as its sources. Do not put raw inputs, secrets
or arbitrary validator exception text into control logs or peer-facing errors.

Keep the existing provider execution observation, schema result and application
validation outcome separate. Schema failure blocks consumption; it does not
fabricate an application validator's rejection. A completed validator returns
passed/failed with bounded reason/evidence. Crash, timeout, unavailable essential
evidence or invalid validator output leaves application validation unverified with
an explicit error. No suitable validator also means unverified, with that reason.

Use restricted decision workers with the Q4 pool/resource boundaries and a
two-second default validation attempt. Permit at most one additional local
validation attempt after a transient execution error, within authority, evidence
expiry and deadline. Do not repeatedly rerun a genuine rejection until it passes.
Revalidation needs an explicit reason such as new evidence or an approved check
version; retain earlier outcomes and recheck whether the original contract's
required criteria are still met. A newer permissive check cannot silently rewrite
the criteria pinned to the dependent step.

Required validation blocks dependent dispatch until it passes. For a still-pursued
goal, failed validation can trigger approved alternatives/replanning within Q4
limits. An error may instead await restored evidence/dependencies. Any external
refresh or new execution request still consumes its normal request unit and
respects retry safety. Local validation attempts have their own small bound and
do not create free external work. Late results never reopen terminal goals.

## Local performance and optional selection

Record observed accept/decline, provider terminal/uncertain status, schema and
application validation outcome, acceptance latency, accepted-to-terminal duration,
and attribution/reason. Scope each sample to provider, capability and exact
contract. Deduplicate by task/request/validation identity; transport retries do
not create extra successes. Unknown/unverified outcomes stay separate from
validated success. Policy-compliant decline, requester cancellation and requester
validator outages do not automatically count as provider failure.

Keep a 30-day default local evidence window, with sample count and censoring
visible. Do not publish shared ratings or trust scores. Default collaborator
selection uses a durable rotating cursor over the stable ordered eligible set,
then bounded candidate fallback. A new candidate is not automatically ineligible
for lacking history. Eligibility always checks membership, contract, policy and
constraints before ranking and again at dispatch.

Owners may activate a replaceable bounded ranking strategy using permitted local
evidence. It cannot alter eligibility, authorise disclosure or modify the records
it ranks. No universal score formula is introduced. Test incentive/selection bias
and malicious behaviour separately; good history never relaxes security controls.

## Approved defaults

All durations are maximum defaults, subject to earlier source/owner expiry.
Configurable values are not benchmark or deletion-enforcement guarantees.

| Item | Initial value | Interpretation |
| --- | --- | --- |
| Decision-observation freshness | 5 minutes | Historical storage does not make an old fact current. |
| Task input / pre-acceptance decision metadata | 24 hours | Absolute expiry from first collection/receipt; retries/copies do not restart the clock. |
| Task result content | 7 days | From creation, clamped to source-derived and owner expiry. |
| Observation/evidence content | 7 days | From creation/receipt, clamped to its sources; freshness remains separate. |
| Settled task/audit/performance history | 30 days | Safe minimal metadata only; no embedded raw payloads. |
| Control-record backup retention | 7 days | Encrypted; excludes input/result/observation/evidence values and their artifact bytes by default. |
| Maximum artifact / agent artifact quota | 64 MiB / 1 GiB | Configurable, quota reserved before transfer; separate from Q4 JSON limits. |
| Concurrent artifact transfers | 2 per agent | Separate bounded pool; no unlimited transfer lane. |
| Transfer idle / total timeout | 30 / 120 seconds | Clamped to remaining task/input/authority window. |
| Partial-object cleanup | At most 15 minutes | Earlier content/authority expiry wins; partial data is never exposed. |
| Validator attempt / additional local attempt | 2 seconds / 1 | Within the Q4 decision-worker resources and original bounds. |
| Validation reason/error metadata | 64 KiB | Safe schema-validated codes/details; larger permitted evidence uses artifacts. |

The 30-day history clock starts after the work is settled. Keep minimal safety
and cumulative-accounting records while still needed for live goals, unresolved
effects/reservations or replay prevention; never discard them to fabricate free
capacity or an unused allowance. Delete raw content on time independently. Retiring
an authority with unresolved work needs an explicit audited closure procedure in
Q6. Retention cannot silently make a previously uncertain operation safe to retry.

## Expiry, derived content and deletion reports

Set an absolute `deleteBy` at collection/transfer. Copies and retries retain the
original bound. Shared or derived content inherits the earliest relevant source
expiry plus any tighter recipient rule. Summaries, extracted features and error
attachments count as derived content; a model summary is not an exemption.
Separately authorised retention/declassification needs explicit original-owner
policy, not another participant's assertion.

Before admitting work, check that required content can remain available through
the proposed use/deadline. If an earlier expiry is intentional, make that constraint
visible. On essential-data expiry, deny retrieval and fresh use, stop affected
execution safely, and block further pursuit that requires the missing evidence.
Never extend retention because work is running. Preserve task expiry/cancellation,
execution observation and result-validation state separately under Q1/Q2.

Task expiry does not automatically erase a still-retained result: authorised
retrieval can return late/expired-task content within its data lifetime while
clearly exposing the task outcome. After content deletion, return a content-expired
outcome rather than pretending that no task existed or that it was never accepted.

Deletion reports distinguish access blocked, local content removal, remaining
authorised backup copies, failed cleanup and remote unconfirmed deletion. Revoke
access immediately at expiry; attempt local cleanup with bounded retries and
escalate persistent failures to the owner. Volume/snapshot/replica mechanics and
disk-remanence limits are explicit Q6 operational checks, not a claim that an API
response proves physical erasure. A peer's deletion acknowledgement is a report,
not independently verified erasure of an external host.

## Backups and restoration

Default automated backups protect encrypted control definitions, policy/method
activations and necessary safe state/accounting metadata. Payload/value tables
and artifact objects are excluded, including raw values in knowledge/error/event
records. Q6 must keep these storage/export boundaries enforceable. Host-level
snapshots, WAL archives or third-party backup tools containing excluded data need
the same explicit payload-backup policy; no accidental hidden retention exception.

For payload backups, the original owner's policy must explicitly permit the
copies, their access, expiry/deletion method and restoration behaviour. Reject a
backup profile that cannot honour applicable retention. No payload backup is
silently enabled merely because the default control backup lasts seven days.

Restoration applies current time, revocation/deletion records and expired-data
markers before reopening access or dispatch. Backups cannot restore expired
approvals, old worker authority, spent units as unused, deleted content or former
network membership as fresh permission. Reconcile all external effects under Q2.
An old control backup may also lack later allocation/consumption records. Freeze
affected allocations and dispatch until their usage/intent state is authoritatively
reconciled; if it cannot be recovered, block or explicitly retire the affected
authority rather than infer that missing records mean unused allowance.
If payloads are missing after disk-loss recovery, show that explicitly and block
dependent work rather than fabricate evidence or automatically repeat execution.

## Concrete design and completion boundary

[Knowledge/data contracts](../../docs/contracts/v1/knowledge-and-retention.md),
[reference data profile](../../docs/contracts/v1/reference-data-profile.json), and
[offline examples/checker](../../docs/contracts/v1/verify_data.py) formalise Q5.
Q6 additionally specifies online original-authority disclosure claims and physical
storage/backup boundaries. Actual transfer, deletion, validation, storage and
adversarial enforcement remain pending runtime tests under Q7.
