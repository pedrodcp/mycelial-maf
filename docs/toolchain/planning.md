
## Registered planner evidence (ticket 29 partial implementation)

Installed `resolve_input` and `condition_input` callbacks now return exact local
`ArtifactRef` records. The planner resolves registered canonical JSON only after
checking identity, minimal-control consent, current source expiry and immutable
provenance. Callback-supplied raw values are rejected. A missing goal input and
an absent condition adapter may still provide static `{}`; they introduce no
external value or new authority. Condition identity includes its registered
reference, so changing a source with identical bytes cannot silently rewrite a
pinned dependency.

A generated plan body is itself registered content. The default retainer uses
the actual caller's ordinary owner-authorised `OriginStore` ingestion outside
the planning transaction, requiring `owner:artifact:manage`. It never borrows
privilege from `owner:goal:manage`. An explicit installed
`retain_plan(bytes, source_refs, delete_by) -> ArtifactRef` callback may replace
that default. Activation repeats owner, goal, method, condition and source checks
after retention returns, then binds the exact body and source identities. A
callback crash or lost authority cannot commit a plan or reset spent revisions.

`StepEvidence.output_ref` must identify the actual registered checked output;
provider completion and unbound raw `output` values cannot satisfy dependencies.
Nonempty `GoalEvidence.value` snapshots must likewise have an exact matching
registered reference, with freshness clamped to current source retention. Empty
static `{}` with no references carries no external data.

Legacy plan bodies without retention bindings are quarantined and inaccessible.
Their plans, spent revisions, accepted step identities and unknown work remain
recorded. This partial slice adds guards and quarantine; approved physical cleanup
is still pending and no erasure result is claimed.

A goal's submitted input identity is immutable: the local registered ID is loaded
first and its actual digest is materialised when the submitted reference omits it.
A supplied digest must match. A resolver may return that same owner/ID/digest,
with optional media labels, but cannot replace it with another registered object
or reinterpret a remote alias. Transformations must first be registered as derived
content and the goal must submit that actual derived reference. Remote copies need
an independently approved authenticated ingestion seam; they fail closed here.

Registered goal input resolvers may materialise the declared local object's digest,
but may not replace its owner, ID or declared digest. Register transformations as
derived content first and submit that exact reference. Unproven remote aliases
remain unavailable. Optional media labels do not change content identity.
