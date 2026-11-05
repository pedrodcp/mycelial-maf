# Q1 design: contracts and states

Decision: Approved by the user on 2026-11-05.
Completion: Q1 design artifacts complete and verified. Q1–Q7 now form the implementation-ready baseline; application code is pending.
Updated: 2026-11-05

This design consolidates Q1 of the [product specification](spec.md). The user
approved D1–D6, including failure cleanup and suspension withdrawal. Concrete
[schemas, transition rules, permissions, and examples](../../docs/contracts/v1/README.md)
formalise that decision. The completed Q2–Q7 designs supply the remaining mechanisms.

## Review choices

| Choice | Agreed design | Consequence |
| --- | --- | --- |
| D1: Message format | Versioned JSON messages; JSON Schema Draft 2020-12 for structures; camelCase field names. | Python is the first implementation, while other languages can implement the same contracts. |
| D2: Identity and versions | UUIDv4 record IDs; exact immutable capability references; separate identities for requested work and individual requests. | Retransmission can be distinguished from another attempt. A changed contract cannot silently replace the requested one. |
| D3: State representation | Separate task lifecycle, execution observations, cancellation progress, and result validation. | A task can be expired while remote execution remains unconfirmed. |
| D4: Goal transitions | Serialise local goal changes; terminal goals do not reopen. Failed goals request cancellation of unfinished work. Suspended goals withdraw unanswered requests while accepted work may finish. | Failure cleanup and suspension handling are made explicit. Neither action falsely confirms that remote work stopped. |
| D5: Plans and dataflow | Immutable plan revisions with an acyclic dependency graph, explicit input bindings, and versioned approved methods. | Dependencies and revisions can be inspected; received messages do not supply executable planning code. |
| D6: Events and races | Durable receipt, duplicate recognition, local receipt ordering, and durable outgoing intents. | Repeated events do not create duplicate work. Cross-agent delivery races still require reconciliation. |

## Formats and record ownership

- Use UTF-8 JSON for protocol messages. Validate message structure before use.
  Reject duplicate object keys and non-JSON numeric values. Size, nesting, and
  parsing-work limits are specified in Q4/Q6.
- Use JSON Schema Draft 2020-12 for message, input, output, and decision-metadata
  structures. Bundle permitted schema references locally. A received schema must
  not cause automatic network retrieval or arbitrary code execution.
- Use camelCase wire fields, including the agreed `lastUpdatedAt` field.
- Use UUIDv4 for framework-generated agent, network, goal, plan, request, task,
  operation, and command/message IDs. Bind creator-supplied IDs to authenticated
  identities. Possession of an ID grants no authority.
- The network service owns membership and directory records. The agent managing
  a goal owns its goal and plan records. A provider owns its acceptance decisions
  and task execution records. A requester owns its validation records.
- Remote participants provide authenticated observations, not direct writes to
  another owner's goal state, approvals, policy, or private records.
- Mutable records have a monotonic `revision` number. Conflicting updates require
  rereading current state; they must not overwrite a newer owner command.
- Persist timestamps in UTC using an RFC 3339 profile with `Z`. Operational clock
  assumptions and allowed uncertainty must be specified in Q3/Q4/Q6.

## Capability identity

The capability body contains the provider identity, name, version, description,
`lastUpdatedAt`, input/output schemas, supported constraints, and retry safety.
Add a `decisionMetadataSchema` to describe the metadata used before input transfer.
This keeps the acceptance interface separate from the full execution input.

Identify the expected contract with:

| Field | Meaning |
| --- | --- |
| `providerAgentId` | Participant offering this published contract. |
| `name` | Capability name within that provider's offerings. |
| `version` | Exact published version; no implicit "latest" or version-range substitution. |
| `sha256` | SHA-256 digest of the capability body canonicalised using RFC 8785. The digest field itself is outside the hashed body. |

Published contract bodies are immutable. Publishing a changed definition requires
a new version. Directory contact and availability information are separate and
can change without rewriting an accepted contract. The provider sets the
definition's update timestamp; the directory separately records when it received
the publication. Neither timestamp proves truth or availability.

The requester and provider retain the exact agreed body or its immutable
reference. A digest detects a content mismatch; it does not authenticate the
provider or prove honest implementation. Authentication and current policy still
apply. Controlled upgrades follow C4 of the product specification.

## Work-request contract

Each logical command has `protocolVersion`, `kind`, `messageId`, `sentAt`,
`networkId`, `senderAgentId`, `recipientAgentId`, and `payload`. Related work also
carries correlation and causation references where applicable. Authentication
credentials remain outside these business records.

The first work-request payload contains:

| Field | Meaning |
| --- | --- |
| `requestId` | Stable identity of this particular request to this provider. |
| `operationId` | Identity of the intended work across attempts, used for correlation and supported retry-safety checks. It is not a global exactly-once guarantee. |
| `rootGoalRef` | Original goal's agent and goal IDs; identifies the shared allowance authority. |
| `parentTaskRef` | Parent provider/task IDs for delegated work; absent for a direct goal step. |
| `capabilityRef` | Exact immutable capability reference described above. |
| `decisionMetadata` | Permitted metadata conforming to `decisionMetadataSchema`. |
| `inputDelivery` | `deferred` by default; `inline` only under explicit disclosure policy. Includes input or a transfer description as permitted. A reference alone grants no access. |
| `acceptBy` | Latest acceptance boundary. |
| `inputDueBy` | Required when necessary input will be delivered later. |
| `completeBy` | Mandatory overall task deadline, including waiting. |
| `requestUnitRef` | Reference to the request unit allocated by the original goal's agent. Proof and verification are designed in Q2/Q3. |

Resolve requester-policy defaults before sending agreed terms. Require
`acceptBy <= inputDueBy <= completeBy` when deferred input is required, otherwise
`acceptBy <= completeBy`. Inherited constraints can tighten these deadlines.
The provider accepts the proposed terms or declines; it does not change terms
silently. Counteroffers remain outside the first version.

The provider's durable request decision is one of `pending`, `accepted`,
`declined`, `withdrawn`, or `expired`. Acceptance includes a provider/task reference
and the accepted terms. Decline includes a reason code and optional retry guidance.
Initial reason codes include `busy`, `contract_unavailable`, `policy_denied`,
`deadline_elapsed`, and `invalid_request`. Authentication failures remain access
errors rather than a way to disclose private refusal details.

A requester's missing reply is an unknown observation of the provider's decision.
It is not evidence that the provider declined or let the request expire.

### Repeated delivery and withdrawal

- Scope request deduplication to the authenticated requester and `requestId`.
  Repeat delivery with the same semantic content returns the stored decision and
  task reference. The same ID with changed content is a conflict.
- Another execution attempt has a new request identity and consumes another
  request unit, even if `operationId` is retained. Retry safety and reconciliation
  still determine whether another attempt is permitted.
- A withdrawal can arrive before the original request. Record its closure against
  the authenticated requester/request identity so delayed delivery cannot start it.
- Acceptance and withdrawal are serialised at the provider. Withdrawal first
  means no task starts. Acceptance first returns the existing task reference;
  apply the agreed achievement/expiry/cancellation rules to that task.
- Acknowledge a decision only after its required records are durable. Deduplication
  retention and recovery guarantees are completed in Q2/Q5; do not claim permanent
  exactly-once execution after records have expired.

## Task records and states

Keep separate fields rather than using one status to imply several outcomes:

| Field | Values or contents |
| --- | --- |
| `lifecycle` | `open`, `completed`, `failed`, `cancelled`, `expired`. |
| `progress` | For open work: `waiting`, `ready`, `running`, `recovering`. Terminal records can still carry unsettled execution observations. |
| `waitReasons` | A set, such as missing input, required approval, capacity, dependency, unavailable authority, budget, or security suspension. More than one can apply. |
| `executionObservation` | Provider-reported or locally established `not_started`, `running`, `completed`, `failed`, `stopped`, or `unknown`, with source and observation time. Preserve previous observations in history. |
| `cancellation` | `none`, `requested`, `confirmed`, or `unconfirmed`, with reason and evidence references. |
| `schemaValidation` | `pending`, `passed`, or `failed` for an available output; record absence separately. |
| `resultValidation` | `pending`, `passed`, `failed`, or `unverified`, with the check version, reason, and evidence references. Validator execution errors leave the result unverified and record the error. |
| Result and lineage | Permitted result references; requester/provider, accepted contract, request/operation, goal/plan-step, parent task, deadline, and request-unit references. |

Persist the time a task becomes ready so a runtime restart does not itself reset
its queue position. The priority-increase formula and repeated blocking rules are
Q4 decisions.

An accepted task starts open. It waits until prerequisites pass, becomes ready,
and can then run within the provider's configured capacity. Current authority and
constraints are checked at execution boundaries, not preserved merely by a ready
status. Missing required input follows T13. Interrupted or uncertain work enters
recovery without automatically executing again.

`completed` preserves the provider's report of finishing execution. It does not
establish schema validity, requester validation, or goal achievement. Validation
failure follows V3/V4. `failed` records a definitive task failure and reason; it
does not erase uncertainty about external effects.

An expired task cannot start further capability work or reopen from a late input
or result. If it may already be running, request cancellation and retain actual or
unknown execution observations. Mark a task cancelled only after cessation is
confirmed, including affected delegated work; completion racing with cancellation
remains completion, not a fabricated cancellation.

For example, this partial task view is valid in meaning:

```json
{
  "lifecycle": "expired",
  "executionObservation": {"state": "unknown"},
  "cancellation": {"state": "unconfirmed"},
  "resultValidation": {"state": "unverified", "reason": "no_result"}
}
```

It says that the work deadline passed. It does not say remote execution stopped.

## Goal records and transitions

Store the owning agent/owner, a versioned structured goal-type reference, input,
constraints, approved satisfaction and optional terminal-failure checks, priority,
budget limits and usage, current plan reference, blockers, and next reassessment.
Goal definitions and approved check/method versions do not silently change under
existing instances. Authorised management changes are versioned and audited.

Use `active`, `blocked`, `suspended`, `achieved`, `failed`, `cancelled`, and
`expired` for the goal lifecycle. Record satisfaction separately as `satisfied`,
`unsatisfied`, or `unknown`, with evidence and evaluation time.

| Trigger | Transition and task handling |
| --- | --- |
| A finite goal's satisfaction check passes in time | `achieved`; stop new plan dispatch; withdraw unanswered requests; let valid accepted tasks finish. |
| A standing goal's desired state is satisfied | Remain active, report satisfaction, and wait for relevant events/checks. Do not finish merely because satisfaction is currently true. |
| No permitted progress is currently possible | `blocked`, with reasons and bounded reassessment. Independent ready steps keep a partly obstructed goal active. Accepted tasks may still supply results. |
| Owner suspends pursuit | `suspended`; stop new dispatch and withdraw unanswered requests. Accepted work may finish within valid authority. Resume only through an authorised owner command. |
| Owner cancels pursuit | `cancelled` for goal pursuit; withdraw unanswered requests and request cancellation of unfinished tasks. Child stopping progress remains separately visible and may be uncertain. |
| A declared terminal-failure condition or definitive inability is confirmed | `failed`; stop dispatch, withdraw unanswered requests, and request cancellation of unfinished tasks. Preserve completed and uncertain effects. |
| A configured finite-goal deadline passes without confirmed achievement | `expired`; apply G15 and retain late results without automatic achievement. |

Terminal goals do not reopen automatically. Additional allowance does not reopen
them or resume an explicitly suspended goal. Standing-goal child task expiry does
not by itself expire the standing goal.

### Time and concurrent transitions

- Check deadlines with a half-open rule: a transition requiring an unexpired
  deadline is permitted only while the deciding runtime's current time is strictly
  before it. At equality, the deadline has been reached.
- Confirm goal achievement at the goal-owning runtime. Evidence arriving after
  expiry cannot retrospectively mark that goal achieved, even if a provider says
  it completed earlier. A provider's task can have completed on time while its
  requester lacked evidence to confirm the goal on time.
- Serialise owner commands, satisfaction decisions, expiry, and plan activation
  through the goal's local revision. No later event may erase an earlier terminal
  transition. Recheck time and constraints when committing a local transition.
- Use recorded provider decision time when reconciling timely acceptance with a
  late reply. Do not treat sender timestamps as a trusted global ordering service.
- Require operationally acceptable clocks. If required time bounds cannot be
  established, block new time-dependent work rather than invent a grace period.
  Q3/Q4/Q6 specify clock uncertainty thresholds and response-time bounds.

## Plans, approved methods, and dataflow

- A plan revision is immutable and belongs to one goal. Record its method/version
  references, steps, dependencies, and reasons for selection. One revision is active
  at a time. Plan-revision attempts consume the agreed separate allowance.
- Represent steps as an acyclic graph. A step invokes a capability or a structured
  subgoal using an approved method. Bound method recursion, graph size, and search
  using owner limits; method preference has a stable developer-defined order.
- Bind each input explicitly to a constant, a goal input, or a permitted preceding
  step output. Bindings select data, not executable expressions received from peers.
- A dependency specifies required completion, schema conformance, and whether
  requester-controlled application validation must pass. Unverified results cannot
  satisfy a dependency that requires application validation. Owner policy can
  impose stricter requirements.
- Method conditions and goal checks are local, owner-approved developer extensions.
  Wire records carry approved references and data, not remotely executable code.
  Isolation and runtime budgets for extensions are defined in Q2/Q6.
- Replanning changes pending steps. Preserve accepted tasks, their contract and
  lineage, and uncertain effects. Do not create another attempt merely because a
  new plan revision replaced the old one. Link retained work explicitly.
- Exchange only permitted lineage and input metadata. A participant does not gain
  access to the original owner's complete goal, private plan, or other results.

## Events, receipt ordering, and outgoing work

Use an authenticated source identity and a stable source-supplied `eventId`.
External event IDs may be bounded opaque strings; framework receipt records use
UUIDv4. Include a versioned event type, schema-validated payload, optional subject
and source revision, optional occurrence/expiry time, and correlation references.

- Deduplicate on authenticated source and event ID. Identical content returns the
  existing receipt; changed content under the same identity is a conflict. Do not
  overwrite the original event.
- Record receipt and a pending inbox item durably before acknowledgement. Expired
  or irrelevant events may be recorded as ignored according to retention policy;
  they must not silently create fresh work.
- Use durable local receipt order for processing. There is no global cross-source
  event order. Source timestamps alone must not overwrite newer external facts.
  Application event handlers use declared source revisions or fresh observations
  when ordering matters.
- Process a goal update and its resulting local work/message intents in one local
  transaction. Send those messages afterward. Persist processing completion so
  restart does not turn the same event into another work instance.
- Recheck goal status and authority before claiming an outgoing intent for dispatch.
  Serialise that claim with local goal changes. A request already claimed or sent
  when a goal changes is in flight and follows withdrawal/reconciliation rules.
- Receiver-side acceptance, withdrawal, deduplication, and task creation use local
  atomic decisions. No local transaction claims atomic control over a remote
  provider or an external side effect.

## Review boundary and completion evidence

Approval covers the formats, state model, and transition rules, including failure
cleanup and suspension withdrawal. Numeric defaults, identity proofs, worker
isolation, storage topology, retention periods, and production readiness remain
outside Q1's completion boundary.

Q1 is closed at the design level. The [contract artifacts](../../docs/contracts/v1/README.md)
contain the machine-readable schemas, transition/permission matrices, and synthetic
valid/invalid examples. The offline checks cover 47 schema definitions, 77 example
outcomes, and 35 transition guard examples. These checks do not implement the
framework or establish runtime security/capacity. Explicit handoffs in the
transition document retain the mechanisms and parameters belonging to other groups.
The completed Q2–Q7 designs close these handoffs at the specification level.

## Format references

- [JSON Schema Draft 2020-12](https://json-schema.org/draft/2020-12).
- [RFC 9562: UUIDs](https://www.rfc-editor.org/rfc/rfc9562.html).
- [RFC 3339: Internet timestamps](https://www.rfc-editor.org/rfc/rfc3339.html).
- [RFC 8785: JSON Canonicalization Scheme](https://www.rfc-editor.org/rfc/rfc8785.html).
