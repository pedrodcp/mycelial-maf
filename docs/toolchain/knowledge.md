# Owner observations and decision freshness

Ticket [25](../../.scratch/framework-implementation/issues/25-observation-provenance-and-freshness.md)
implements the Q5 observation slice. Artifact streaming, requester validation,
cleanup and backups retain their own tickets and qualification gates.

Owners inspect provenance through authenticated `GET` routes:

```text
/v1/owner/agents/{agentId}/observations?limit=25&cursor=...
/v1/owner/agents/{agentId}/observations/{observationId}
```

`KnowledgeClient.observations(PageRequest(...))` and `.read(id)` use these routes.
`mycelial knowledge list/show` uses the native owner login and the same SDK. All
reads require current `owner:records:read` relationships to that exact agent.
Pages contain 1–100 records and use caller/network/agent-bound UUID keysets;
concurrent insertions may appear on a later traversal, not a snapshot. No peer
read, ingestion or decision-authority route is provided.

`ObservationRecord.contentState` reports `available`, `expired` or `missing`.
`decisionView` reports current eligibility separately: stale history can remain
available, and surviving metadata cannot make missing values usable. List/show
return metadata, not raw values. Values remain in the existing excluded
`payload.origin_contents` store. Future artifact retrieval must apply its own
original-authority checks; possessing a content ID grants no access.

## Installed ingestion and decision seam

`KnowledgeReader` is the replaceable owner-inspection/decision interface accepted
by the HTTP factory; `KnowledgeStore` is the initial PostgreSQL implementation.
Ingestion is an explicitly installed compatibility seam, following the existing
original-content registration pattern. Production domain adapters remain an
application responsibility; no automatic general-purpose fact ingestion is
activated by service startup.

Reviewed application code constructs an immutable `FactType` with a bounded JSON
schema, accepted local check/adapter identities, freshness seconds and optional
strongest-first source ordering. The definition digest binds all these choices.
The caller must have explicitly approved this installed configuration; it is not
constructed from peer reports, model output or arbitrary owner HTTP content.
Changing its schema, sources, ordering or freshness creates a different fact
reference. Installation and metadata labels must exclude credentials and tokens,
minimise personal data, and use opaque subject/context keys. The core cannot infer
whether arbitrary application strings are secrets. Received peer claims always
remain `reported`, even if the peer asserts `checked`.

`KnowledgeStore.record` requires current owner record, policy-management and
artifact-management relationships. It references already registered original or
derived content, whose original-authority lineage, classification and retention
are independently established by `OriginStore`. Minimal control retention consent
is mandatory. New observations never self-declassify or extend source retention.
Values must be canonical JSON, at most 64 KiB, with depth bounded by the existing
strict decoder. Custom schema validation uses the existing bounded subprocess
with no credentials or reference fetching. Labels and metadata are bounded;
metadata reservations are 17 KiB per observation. There are at most 128 historical
observations per exact fact/subject/context bucket. Capacity refuses admission
instead of evicting conflicting evidence. Content storage is charged separately
by original-content registration, which is deliberately a separate operation;
a rejected observation can leave independently retained original content.

Receipt and source time are independent. Freshness defaults to 300 seconds and
ends at `min(observedAt, receivedAt) + factTypeFreshness`, clamped to original
retention and the seven-day knowledge default. Installed freshness overrides are
bounded to 1–604800 seconds. Missing, naive or future source times cannot become
current trusted facts. Exact observation retries retain the initial receipt,
freshness and deletion bounds; a changed binding for the same ID conflicts.
Reusing retained content does not refresh its original deletion bound.

`require_decision(connection, fact, subject, context)` is called by an installed
adapter inside the caller's already authorised planning/policy transaction. It
locks the same authority fence, returns only fresh checked evidence and its
observation IDs/valid-until, and raises `knowledge_evidence_missing` or
`knowledge_ambiguous` to block dependent work. Call it again at each protected
recheck; do not cache an earlier successful result as permission. No default
adapter projects observations into policy identity, disclosure authority, provider
validation or external reservations. Those authorities still require their own
live checks.

Conflicts coexist. Equal canonical value digests may agree; conflicting values
at the highest explicitly approved source rank block. With no ordering every
accepted source has equal rank. A newer checked observation can explicitly
supersede one older observation in the same exact bucket. Merely receiving a
newer value cannot resolve a conflict. Supersession survives replacement expiry
or loss: old evidence cannot reappear as a convenient fallback. A missing value
at the selected rank blocks rather than silently selecting another assertion.
No last-write-wins, majority vote or model-based resolution is used.

## Persistence and operational limits

Operator migration `0020_observations` adds append-only observation metadata and
an indexed bucket. Runtime roles receive `SELECT,INSERT` only, without update or
delete rights. Schema startup rejects older revisions; downgrade is unsupported.
The shared authority lock serializes retry/conflict decisions, consent changes,
quota charges and metadata insertion. Rollback cannot acknowledge an observation.
The original-content value store remains separately retained and absent from
control-only backup boundaries. This ticket denies expired reads/use immediately;
physical cleanup/reporting and backup mechanics remain tickets 29–31.

Tests at the public owner and installed adapter seams cover provenance, SDK
response binding, CLI delegation, duplicate races, restart reconstruction,
source precedence, trusted supersession, future/untrusted/stale reports, missing
and expired content, owner/agent/cursor denial, schema denial, forced SQL rollback
and knowledge-dependent planning. Exact qualification evidence is recorded in
[the PR evidence](../../.scratch/framework-implementation/25-pr.md). Local Linux
component compatibility does not qualify supported topologies, sandbox isolation,
reference workloads, soak or release readiness.
