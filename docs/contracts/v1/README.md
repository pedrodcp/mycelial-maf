# Mycelial contract design v1

The additive [decision extension profile v1](decision-extensions.md) records ticket
20's approved fixed decision outputs, explicit adapter/ranker roles and job timing.

Design status: Q1–Q7 closed on 2026-11-05; specification artifacts verified.
Application implementation, deployed security and release measurements are pending.
Protocol version: `1`. This is not a software release or implemented service.

This directory formalises the approved
[contracts-and-states design](../../../.scratch/framework/contracts-and-states-proposal.md)
under the [product specification](../../../.scratch/framework/spec.md).
The schemas, semantic rules, and transition/permission tables together define Q1.
A structurally valid message is not automatically authorised or safe to repeat.

## Files and entry points

- [protocol.schema.json](protocol.schema.json): one self-contained JSON Schema
  Draft 2020-12 bundle. Its root validates `ProtocolMessage`. Select another record
  through `#/$defs/<Name>` using the same local bundle.
- [state-transitions.md](state-transitions.md): state changes, permissions,
  mandatory semantic checks, and handoffs to the other design areas.
- [transitions.json](transitions.json): the same transition rules in structured
  form, with named guard predicates and illustrative guard evaluations.
- [examples.json](examples.json): synthetic valid/invalid records and invalid
  JSON inputs. None contains real user data or credentials.
- [verify.py](verify.py): an offline checker for the design artifacts and examples.
- [verification-requirements.txt](verification-requirements.txt): pinned versions
  for these checkers only. Q6 separately selects framework runtime lines; no
  application dependency lock or runtime is created by this verification environment.
- [execution-and-recovery.md](execution-and-recovery.md): approved Q2 records,
  allocation/recovery rules, supervision and capacity invariants.
- [execution-examples.json](execution-examples.json) and
  [execution-transitions.json](execution-transitions.json): Q2 record/failure examples.
- [verify_execution.py](verify_execution.py): offline verification of those Q2 artifacts.
- [identity-and-membership.md](identity-and-membership.md): approved Q3 token/trust
  profiles, mappings, scope matrix, memberships, sessions and key lifecycle.
- [identity-examples.json](identity-examples.json) and
  [verify_identity.py](verify_identity.py): synthetic Q3 records and offline checks.
- [policy-and-limits.md](policy-and-limits.md): Q4 policy/activation, single-use
  approvals, dispatch rules, scheduling and standing-goal renewal.
- [reference-limits.json](reference-limits.json): approved configurable starting values.
- [policy-example.toml](policy-example.toml), [policy-examples.json](policy-examples.json)
  and [verify_policy.py](verify_policy.py): illustrative configuration/records and
  offline checks, not a runtime policy engine.
- [knowledge-and-retention.md](knowledge-and-retention.md),
  [reference-data-profile.json](reference-data-profile.json), [data-examples.json](data-examples.json)
  and [verify_data.py](verify_data.py): Q5 provenance, artifacts, validation and data lifetimes.
- [openapi.json](openapi.json), [api-routes.json](api-routes.json),
  [api-examples.json](api-examples.json) and [verify_api.py](verify_api.py): Q6 API
  shapes and disclosure bindings, checked against OpenAPI 3.1.
- [reference-applications.json](reference-applications.json) and
  [reference-dataset.csv](reference-dataset.csv): exact Q7 synthetic capability
  contracts and independent expected fixtures; no production dataset.
- [verify_spec.py](verify_spec.py): one entry point for all design checks,
  requirement/acceptance/test mapping, milestone/readiness status and local links.

Primary record entry points are `CapabilityPublication`, `WorkRequest`,
`WorkTerms`, `RequestDecision`, `ProviderTaskObservation`, `TaskView`, `GoalRecord`,
`GoalTypeDefinition`, `PlanRevision`, `PlanningMethod`, `EventSubmission`,
`EventReceipt`, `GoalCommand`, and `OutgoingIntent`.

## Message and schema profile

Use UTF-8 JSON and the RFC 8785 supported JSON data profile for deterministic
content fingerprints. Reject duplicate keys, non-finite numbers, unsupported
integers, and unpaired Unicode surrogates rather than silently changing content.
Applications needing exact integers outside that profile can use schema-declared
strings or separately transferred artifacts. Do not silently round them.

Framework IDs are lowercase UUIDv4 strings. Source event IDs may be stable opaque
strings, scoped to the authenticated source. Dates use the RFC 3339 UTC `Z`
profile, with calendar validation enabled. Unknown envelope fields and unsupported
protocol versions are rejected. Application values are validated separately
against the selected capability or event schema.

The capability's `supportedConstraints` is a JSON Schema describing its accepted
application-constraint object. `decisionMetadataSchema` describes the permitted
pre-acceptance metadata; `inputSchema` describes execution input. An empty set of
supported application constraints can be declared with an object schema whose
`maxProperties` is zero. Global deadlines, membership, permissions, and budgets
remain mandatory regardless of these application schemas.

Only bundled local schema references are permitted in this version. Received
schemas do not choose a validator dialect or trigger remote retrieval. Pin the
Draft 2020-12 dialect explicitly; custom executable schema keywords are not part
of the wire protocol. Operational parsing, validation and regex resource limits
are specified in Q2/Q4/Q6 and must be enforced by the implementation.

Bindings use RFC 6901 JSON Pointers. Reject unknown step references, duplicate
step/dependency IDs, dependency cycles, missing dependency declarations, and
overlapping input targets. A plan template names capability requirements; the
outgoing request must resolve an exact contract before dispatch. Lower planning
method `preference` values are tried first; equal values are ordered by the
method's name, version, and digest for repeatability. Task scheduling priority is
separate and remains owner-controlled under T16.

`WorkTerms` preserves accepted identifiers, timing, contract identity, and a digest
of the original request, without embedding its raw input or decision metadata.
Required executable input and constraint records are held separately under the
applicable retention rules. Essential missing/expired data cannot be fabricated
or silently replaced to continue execution. Actual retention periods are Q5.

## Verification

Run in an isolated development environment:

```sh
python3 -m venv /tmp/mycelial-contract-check
/tmp/mycelial-contract-check/bin/python -m pip install --only-binary=:all: -r docs/contracts/v1/verification-requirements.txt
/tmp/mycelial-contract-check/bin/python docs/contracts/v1/verify.py
/tmp/mycelial-contract-check/bin/python docs/contracts/v1/verify_execution.py
/tmp/mycelial-contract-check/bin/python docs/contracts/v1/verify_identity.py
/tmp/mycelial-contract-check/bin/python docs/contracts/v1/verify_policy.py
/tmp/mycelial-contract-check/bin/python docs/contracts/v1/verify_data.py
/tmp/mycelial-contract-check/bin/python docs/contracts/v1/verify_api.py
/tmp/mycelial-contract-check/bin/python docs/contracts/v1/verify_spec.py
```

Run the commands from the repository root. The recorded check environment is
CPython 3.14 with pinned verification dependencies, separate from the unimplemented
Q6 application lock. `verify_spec.py` runs all six preceding design checks.
The checker itself has no network
retrieval path. It verifies the meta-schema, formats, local reference policy,
capability fingerprints, application metadata/inline-input/constraint shapes,
cross-field deadlines and lineage, graph invariants, and example guard outcomes.

The transition examples evaluate declared guard values. They do not establish
that authentication, permissions, clocks, safe stopping, persistence transactions,
or cross-agent reconciliation are implemented. Those require the later runtime
and fault/security tests.

Verified on 2026-11-05: 119 schema definitions (47 Q1, 14 Q2, eight Q3, ten Q4,
11 Q5 and 29 Q6);
32 valid Q1 records/messages; 39 invalid
records/messages; six invalid JSON/profile inputs; 37 transition rules; 35 guard
examples. Q2 adds 18 valid and 29 invalid records, five capacity transitions,
18 transition rules and 21 guard examples. Q3 adds 13 valid and 27 invalid records
and 11 declared guard examples. All expected outcomes passed. Decoded claim
fixtures do not verify signatures, MFA flows or real token/proof handling.
Q4 adds 17 valid and 25 invalid records, seven precedence examples, nine declared
dispatch examples, a readiness ordering example and two renewal schedule examples.
Reference-limit/TOML normalisation checks also pass. No concurrent approval or
policy enforcement is implemented by these examples.
Q5 adds 15 valid and 23 invalid records, two lineage examples, nine declared
transfer examples and two restore examples. Q6 adds 11 valid and 13 invalid API
records, 48 OpenAPI operations and exact Q7 capability/fixture identities.
Readiness/traceability covers 107 requirements, 85 acceptance checks, nine planned
runtime test families and seven unstarted implementation milestones.

## Completion boundary

All seven design packages are closed in the [implementation-ready specification](../../../.scratch/framework/spec.md).
The selected library lines, retention/isolation settings, API/CLI and measured
release gates are specified; their implementation and deployed qualification
remain pending. These schemas/checks do not establish production capacity,
cryptographic enforcement, host isolation or a released application.

References: [JSON Schema Draft 2020-12](https://json-schema.org/draft/2020-12),
[RFC 9562](https://www.rfc-editor.org/rfc/rfc9562.html),
[RFC 3339](https://www.rfc-editor.org/rfc/rfc3339.html),
[RFC 8785](https://www.rfc-editor.org/rfc/rfc8785.html), and
[RFC 6901](https://www.rfc-editor.org/rfc/rfc6901.html).

The [structured planning profile](structured-planning.md) records ticket 21's installed planning, durable attempt, dependency and owner inspection boundaries.

The [event reassessment profile](event-reassessment.md) records ticket 22's exact publisher scopes, durable coalescing, periodic checks and retained-work revision seam.

The [root outcome/control profile](goal-outcomes.md) records ticket 23's trusted
criteria, durable root request closure, separate stopping observations and owner
work inspection/cancellation surfaces.

The [standing-goal runtime boundary](standing-goals.md) documents explicit owner renewal, durable accounting and evidence-gated task generation.
