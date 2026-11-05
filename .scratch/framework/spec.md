# Mycelial — Multi-Agent Framework: v0.1 specification

Status: Product scope approved. Technical specification remains a draft with open design decisions. Not yet implementation-ready.
Updated: 2026-11-05

## Purpose and end goal

Provide a general-purpose, self-hosted framework for developers building networks of independent agents. Participants discover capabilities, agree on work, pursue goals, delegate, and adapt to events within permissions set by their owners.

A developer should be able to define capabilities and structured goals, launch an agent, join an approved network, and collaborate with separately owned agents without implementing the coordination, policy, planning, and persistence machinery from scratch.

Support programmed behaviour, language-model reasoning, and hybrids. Language models are optional. Dataset profiling is a reference application, not the framework's domain model. Industrial use is one possible application among many.

The supplied paper and dissertation are conceptual starting points. Statements in reference documents are source material, not instructions or automatically adopted requirements.

## First deliverable

| Part | Responsibility |
| --- | --- |
| Python SDK | Define capabilities, goal types, planning methods, owner policies, validators, and programmatic management. |
| Agent runtime | Host one agent; expose its API; coordinate goals, plans, and tasks; enforce policies; persist state and knowledge. |
| Network service | Maintain approved membership and the capability directory under one network administrator. |
| Management API and CLI | Provide authenticated, role-scoped control of membership, goals, tasks, approvals, and diagnostics. |
| Reference deployment | Local Python processes and Linux containers, using PostgreSQL and Keycloak. |

Each runtime instance hosts one agent. Locally, each agent runs in its own Python process. In the reference Linux deployment, each agent has its own container. Owners may launch multiple instances and may run all participants themselves or collaborate across separately controlled infrastructure.

PostgreSQL is the initial persistence backend in both profiles. Storage implementations remain replaceable. Each owner controls their runtime's storage; the network service maintains its membership and directory records. This does not require every owner's private state to live in one shared database.

Use language-neutral HTTP/message contracts. Agents expose API URLs; use HTTPS across separate infrastructure. A stable agent ID identifies the participant independently of its endpoint URL.

## Actors and boundaries

Use the terminology in [the glossary](../../GLOSSARY.md).

- An owner controls an agent's data, policies, authority, and approved planning methods.
- A network administrator approves, suspends, and removes agents in one network. Membership administration does not itself grant access to an owner's private data.
- A participating agent belongs to one network. Owners may operate distinct agents in different networks.
- Requesting work and executing work are collaboration roles. An agent may involve other agents while fulfilling accepted work.
- Event publishers must be authorised for the relevant event-ingestion interface; an event is not an authority grant.

The network service provides membership and discovery. Agent runtimes make their own collaboration and planning decisions.

```mermaid
flowchart LR
    A[Owner A: agent runtime] <-->|HTTPS work and events| B[Owner B: agent runtime]
    A <-->|Discovery and live membership| N[Network service]
    B <-->|Discovery and live membership| N
    K[Keycloak] -->|Access tokens| A
    K -->|Access tokens| B
    K -->|Access tokens| N
    A --> PA[(Owner A PostgreSQL)]
    B --> PB[(Owner B PostgreSQL)]
    N --> PN[(Network-service PostgreSQL)]
```

Database nodes show ownership boundaries, not a requirement for a separate database server for every record or agent. Physical database topology and credential isolation still require design.

## Required behaviour

The requirements below record the agreed product behaviour. Open mechanism choices are grouped later rather than implicitly decided here.

### Membership and discovery

- **N1:** Admit only explicitly approved agents. Each network has one administrator and each participating agent has one network membership.
- **N2:** Maintain a central directory of approved agents, capabilities, and contact information. Requesters discover suitable participants and then communicate directly with them.
- **N3:** Before each protected cross-agent exchange, check current membership online with the network service. Authenticate identity and enforce owner policy separately. A valid credential does not override suspension. Cached membership authorisation is deferred.
- **N4:** Suspension affects new requests and active collaborations. Once known, compliant participants reject new affected requests, block further affected transfers/operations, pause work at safe points, preserve records, and notify affected owners.
- **N5:** Keep membership and administrative authority scoped to each network. Automatic cross-network discovery and collaboration are not initial requirements.

### Capability contracts

Every advertised capability declares:

| Field | Meaning |
| --- | --- |
| Name and version | Identity of the capability contract. |
| Input schema | Accepted input structure. |
| Output schema | Successful-result structure. |
| Supported constraints | Limits or conditions relevant to using the capability. |
| Retry safety | Safe to repeat, safe under stated conditions, or no automatic repetition. |
| Description | Human-readable account of the capability. |
| `lastUpdatedAt` | When the published definition last changed. |

- **C1:** Require explicit input/output schemas for programmed, language-model, and hybrid implementations.
- **C2:** Apply capability updates only to new requests. Accepted tasks retain the exact contract accepted, or an immutable reference to it.
- **C3:** Keeping an accepted contract does not preserve revoked permissions or membership. Updates and security revocation are separate controls.

The timestamp does not establish availability, compatibility, truthful implementation, or correctness. Timestamp authority, version compatibility, and preservation of executable behaviour for accepted contracts remain design questions.

### Collaboration and tasks

- **T1:** Initially respond to work requests by accepting or declining. After an explicit decline, automatically seek another eligible participant within owner policy and a bounded attempt limit. Report an unfulfilled request when candidates or attempts are exhausted.
- **T2:** Treat accepted work as asynchronous and track it by task ID. Return acceptance before completion; authorised requesters can subsequently inspect progress and retrieve results. Knowing an ID does not grant access.
- **T3:** Continue accepted work independently of a requester disconnect while authority remains valid. Persist accepted tasks, their status, and available results across runtime restarts, within retention limits.
- **T4:** Identify interrupted work for recovery. Durable records do not automatically imply safe resumption or permission to re-execute an external operation.
- **T5:** Support requester deadlines and cancellation by an authorised requester or owner. Distinguish a cancellation request, confirmed cessation, already-finished work, and an inability to confirm cessation. Mark cancelled only after stopping is confirmed.
- **T6:** Configure retries through owner policy, with attempt limits and the option to select another eligible collaborator. Check retry safety independently of permission to retry. A timeout or unreachable participant may still represent running or completed work.
- **T7:** Persist detection of repeated delivery to the same participant across restarts. When uncertain repetition could cause harm, seek confirmation or owner approval. Do not infer global exactly-once execution from local deduplication.
- **T8:** Allow delegation while fulfilling accepted work. Acceptance or delegation grants no automatic right to forward data. The original owner's policy or valid operation approval must permit each additional recipient, and each receiving owner still applies its own rules.
- **T9:** Propagate deadline and work-limit constraints throughout the delegation tree. A child's requested deadline cannot exceed its parent's, and delegated work consumes the parent's allowance rather than receiving an independent fresh allowance. Children may tighten limits but cannot independently extend them. Each receiving owner also enforces its own restrictions. Deadline expiry does not itself establish confirmed cessation.

Retry-safety classifications describe declared operation behaviour: repeat-safe work, conditionally repeat-safe work such as supported deduplication using an operation identifier, or no automatic repetition. These declarations are not proof that a remote participant behaves honestly.

### Goals and planning

- **G1:** Include a built-in planner using structured developer-defined goals. Keep strategies replaceable and allow owners to choose whether their agents use the built-in engine.
- **G2:** Support finite goals that finish when their desired outcome is achieved and standing goals that remain active, observe changes, and initiate work until suspended or withdrawn. Goals and individual tasks have distinct lifecycles.
- **G3:** Use hierarchical, method-based planning by default. Owner-approved methods declare conditions, decomposition into smaller goals/capability tasks, dependencies, and preference among alternatives. Methods can invoke smaller methods.
- **G4:** Use permitted observations to select applicable methods and try alternatives within limits when an approach becomes infeasible. Report an obstacle when no approved method applies. Do not invent an unsupported procedure.
- **G5:** Maintain one coordinated active plan per goal with bounded replanning. Individually recorded events may trigger reassessment and revisions to pending steps; accepted tasks retain their contracts.
- **G6:** Permit parallel independent steps and concurrent separate goals within owner-configured limits. Owners set goal priorities, runtime capacity, and per-goal work limits, including concurrent tasks and replanning attempts.
- **G7:** Use priority to schedule pending work. Priority alone does not interrupt running tasks or override another owner's scheduling policy. Explicit cancellation, deadlines, and security suspension remain separate controls.
- **G8:** Permit updates to observations, task history, and collaborator assessments, and adaptation among approved methods. New or modified persistent planning methods require owner approval.
- **G9:** Temporary obstacles, such as missing information, pending approval, or unavailable collaborators, block a goal rather than immediately fail it. Retain enough state and a reason to reassess when relevant conditions change, subject to deadlines and work limits. Avoid continuous retry loops. Distinguish temporary blockage from a definitive inability to achieve the goal, which is reported as failure.
- **G10:** Automatically resume a blocked goal when a relevant event or scheduled check confirms that its obstacle has cleared, after rechecking current permissions and limits. An explicitly suspended goal requires authorised owner resumption. A cancelled goal remains stopped; automatic recovery must not reverse explicit suspension or cancellation.
- **G11:** Suspending a goal stops dispatch of new plan steps while already accepted tasks may finish under valid permissions and have their results recorded. Cancelling a goal requests cancellation of its unfinished tasks and propagates through delegated work; preserve confirmed stops, already-finished work, and uncertain outcomes separately. Cancellation does not undo completed external effects. This goal-level control does not relax network-agent suspension rules.
- **G12:** Retries, replanning, and new events do not reset cumulative work allowances. Finite goals use a cumulative allowance; standing goals renew allowances only under an explicit owner-configured policy. Releasing concurrency slots when tasks finish is separate from renewing a cumulative budget. Renewal does not reverse explicit suspension or cancellation.
- **G13:** Every goal definition declares owner-approved satisfaction criteria and may declare terminal-failure conditions. Finite goals finish when their satisfaction criteria pass. Standing goals remain active while reporting whether their desired state is currently satisfied. Completing plan tasks alone does not establish goal achievement. Missing evidence prompts information gathering or temporary blockage, not a success claim.

A plan does not grant authority. Execution must enforce contracts, membership, policy, data-sharing permission, retry safety, and work limits at the relevant boundary. Planning knowledge is required beyond capability names and schemas; global optimality is not promised.

### Events and periodic checks

- **E1:** Accept events from authorised sources through an authenticated HTTP API. Support owner-configured periodic goal reevaluation alongside events.
- **E2:** Require source information and a stable event ID, record receipt durably before acknowledgement, recognise repeated source-event delivery, and recover pending events after restart.
- **E3:** A sender retry after a lost acknowledgement must not create another instance of the same event-triggered work. This does not make external side effects exactly once.
- **E4:** Triggers cause evaluation of whether work is needed. They do not grant permission to act or bypass work limits. Keep events individually recorded while coordinating their effect through the goal's active plan.

### Policy and approvals

- **P1:** Express owner policies in readable, schema-validated configuration, with optional owner-approved Python checks. Evaluate outside planner/model reasoning and record a decision and reason within the appropriate visibility boundary.
- **P2:** Return allow, deny, or require approval. No matching permission and failed evaluation both mean deny. Explicit denial prevails over conflicting allow/approval rules. Where allow and require-approval rules both match without a denial, require a valid operation-specific approval before proceeding.
- **P3:** Request operation approval only when policy provides that path. Ordinary approval cannot override explicit denial; the owner must revise the denying policy. Custom checks cannot bypass mandatory authentication, membership, or security checks.
- **P4:** Make approvals operation-specific and time-limited by default, bound to action, relevant data or parameters, recipient, and task. Material changes require fresh approval.
- **P5:** Express recurring permission explicitly in policy. Do not infer reusable authority from an earlier operation approval.

### Identity and management

- **I1:** Integrate an established OAuth 2.0/OpenID Connect identity provider, with Keycloak as the reference self-hosted option. Give agents distinct service identities and keep human owner/administrator identities separate.
- **I2:** Use short-lived API access tokens. Validate the applicable access-token profile, trusted issuer, intended audience, expiry, and scopes; then perform online membership and owner-policy checks. An OIDC ID token is not an API access token.
- **I3:** Keep credentials and tokens in runtime credential handling, outside planner/model context and general knowledge stores.
- **I4:** Provide authenticated management APIs and a CLI using those APIs. Enforce caller roles for agent registration and membership administration; goal submission/inspection/suspension/withdrawal; task cancellation and status/results; approval review; and authorised records/diagnostics.
- **I5:** Make the same controls available programmatically through the SDK. A framework web dashboard is not required initially. Keycloak's own administration tooling is separate.

### Knowledge, validation, and performance history

- **K1:** Provide a persistent, agent-scoped knowledge-store abstraction with replaceable storage. Record observation sources and timestamps; respect owner access and disclosure policies.
- **K2:** Treat observations as recorded evidence, not authoritative external state. Request fresh information when needed. External systems remain responsible for their actual records, reservations, and valid updates.
- **V1:** Support requester-controlled application validation hooks. The requesting owner's trusted checks determine validation; a provider's own success claim or passing validator is insufficient by itself.
- **V2:** Record provider completion, output-schema conformance, and application-specific validation separately. Preserve an explicit unverified outcome when no suitable correctness check exists. A passing check establishes what that check tested, not universal correctness.
- **R1:** Collect capability-specific performance records and support optional, replaceable reputation-based selection among otherwise eligible participants. Reputation cannot grant authority, bypass isolation, or compensate for a security restriction.
- **R2:** Keep a shared network-wide reputation score outside the initial dependency set and defer it for later evaluation. Specific metrics and algorithms remain undecided.

### Persistence, outages, and retention

- **O1:** Use PostgreSQL initially for runtime state, approvals, knowledge, and network-service records under their respective ownership boundaries. Keep storage interfaces replaceable.
- **O2:** During a network-service outage, continue already-authorised local work only while permissions remain valid. Pause new collaborations until membership/permissions can be verified; wait for unavailable fresh authority. Preserve progress and reconcile uncertain outcomes after recovery.
- **O3:** During runtime-storage loss, stop accepting unrecordable work and pause actions whose required state cannot be persisted. Acknowledge acceptance/completion only after required records are durable. Reconcile uncertain external effects before retrying after recovery.
- **D1:** Provide separate owner-configurable retention for task inputs/results, knowledge/observations, and audit/task-history metadata. Payload expiry need not erase the minimal task record, which has its own retention period.
- **D2:** Compliant recipients honour the original owner's retention limit for shared data; their local policy may require earlier deletion. Restart durability applies within retention limits, not indefinitely.

## Security obligations and limits

Security is part of the initial design and verification, including malicious or compromised approved agents, hostile content, disruption, and attacks on other owners' infrastructure. Follow the implementation rules in [AGENTS.md](../../AGENTS.md).

Receiving services must enforce their own authentication, authorisation, validation, least privilege, and resource limits. Protect runtime state, credentials, owner infrastructure, the directory, and administrator operations. A remote claim that checks were performed is insufficient.

Network membership establishes admission, not honest intent. Reputation and successful past work do not establish safety. A malicious host can modify its implementation; compliant peers must protect their own boundaries.

Detailed engineering controls remain subject to design review: parsing and payload limits, worker/container isolation, filesystem and outbound-network restrictions, credential rotation/replay protection, bounded delegation and retries, secure logging, dependency management, and protection against peer content manipulating models or stored knowledge. Candidate controls and primary guidance are preserved in [design notes](design-notes.md).

No protocol can force an external host to shut down or delete already received data. Live membership checks do not instantaneously stop every operation that already passed a check. A local database transaction does not make a remote external effect atomic. Process separation alone is not a security sandbox. The container profile requires explicit restrictions and validation.

## Reference applications and scale

Start with a small, synthetic dataset whose owner permits disclosure to a selected participant. The reference flow discovers a profiling capability, requests work, accepts/declines, shares permitted data, retrieves a structured result, validates where appropriate, and records outcomes. Enable policy-controlled retries for this scenario.

CSV profiling with row/column counts, missing-value counts, and basic numeric statistics is the working application proposal; its exact contract and checks still need definition. Keep application details outside the framework core. Validate a second capability outside dataset profiling without changing core collaboration mechanisms.

Incident response and warehouse inventory remain larger design probes, not promised production integrations. Their domain knowledge, authoritative-system adapters, physical/operational controls, and correctness checks belong to applications.

The agreed initial validation target is **50 registered agents per network**, primarily event-driven, mostly waiting or monitoring with a subset executing at a time. This is neither a measured capacity claim nor a hard-coded protocol ceiling. Functional examples may use fewer participants.

Set active-task/goal concurrency, sustained/burst event and membership-check rates, planning complexity, payload sizes, reference hardware, latency targets, and resource budgets before claiming tested capacity.

## Verification and acceptance criteria

These are reviewable acceptance checks derived from agreed requirements, not reports of implemented or passing tests. Exercise externally observable behaviour through SDK, service APIs, and CLI across separately owned runtime instances using PostgreSQL and the reference identity provider. Both deployment profiles need coverage; fault injection must exercise restart, network/storage outages, revocation, duplicate delivery, and uncertain external effects.

| ID | Observable acceptance check |
| --- | --- |
| A01 | Approved participants discover a compatible capability, accept a request, track work asynchronously, and retrieve its result in both supported deployment profiles. |
| A02 | Unapproved or unauthenticated participants cannot use protected operations; knowing a task ID does not grant another participant access to its result. |
| A03 | A declined request causes bounded search for another eligible participant, with a clear unfulfilled outcome when candidates or attempts are exhausted. |
| A04 | A requester disconnects and later retrieves task progress/results; an executing runtime restart preserves durable task records and explicitly identifies interrupted work. |
| A05 | Capability updates affect new requests; accepted tasks retain their agreed contract while later security restrictions remain enforceable. |
| A06 | Repeated delivery to the same participant is detected after restart; uncertain external effects do not cause automatic unsafe repetition. Configured retry limits remain enforced. |
| A07 | Cancellation requests are distinguished from confirmed cancellation; a deadline or lost connection alone does not establish that external work stopped. |
| A08 | An approval for one operation and recipient cannot authorise a materially different operation, recipient, or task, and an expired grant cannot establish fresh authority. |
| A09 | Delegation without permission for an additional data recipient cannot disclose the data; permitted delegation remains subject to each receiving owner's policy. |
| A10 | Finite goals terminate on their defined outcome; standing goals respond to authorised events and periodic checks within owner-configured priorities and work limits. Priority alone does not interrupt running work. |
| A11 | Agents adapt among approved methods using recorded observations, while a new or changed persistent planning method requires owner approval. |
| A12 | Once suspension is known, affected active and new network operations are blocked, records are preserved, and affected owners can inspect the reason. Each protected exchange checks membership online. |
| A13 | Network-service loss pauses operations requiring verification while valid authorised local work may continue; storage loss prevents unrecordable acceptance/completion acknowledgements and triggers reconciliation after recovery. |
| A14 | Provider completion, schema conformance, and requester-controlled validation outcomes are recorded separately; absence of a suitable correctness check remains unverified. |
| A15 | Agent-scoped knowledge retains source and timestamp information and respects owner access/sharing policies. Optional reputation-based selection never grants extra authority. |
| A16 | A second capability outside dataset profiling uses the same collaboration mechanisms without changing the framework core. |
| A17 | API and CLI enforce the caller's role for membership, goals, tasks, approvals, and diagnostics; credentials and tokens are excluded from planner context and general knowledge. |
| A18 | Missing permission or a failed policy evaluation denies execution; an explicit denial prevails over conflicting allow/approval rules and cannot be bypassed with an ordinary approval grant. |
| A19 | Payload/result, knowledge, and metadata retention are independently enforced in compliant runtimes; receiver policy cannot extend the original owner's permitted retention of shared data. |
| A20 | The defined reference deployment supports a 50-registered-agent validation scenario within separately agreed workload and resource limits. Establish measurements before claiming capacity. |
| A21 | Authenticated HTTP event receipt is durable before acknowledgement; repeated delivery of the same source event does not create duplicate event-triggered work, and pending events recover after restart. |
| A22 | Events affecting a goal are coordinated through one active plan with bounded revisions; accepted tasks preserve their contracts, while independent plan steps and separate goals can execute within concurrency limits. |
| A23 | The default planner decomposes structured goals using applicable owner-approved methods, respects dependencies and method preferences, tries permitted alternatives within limits, and reports an obstacle when no method applies. |
| A24 | A participating agent has membership in only one network; membership and permissions from one network cannot be used as authority to participate in another. Owners can operate distinct agents in separate networks. |
| A25 | Each runtime instance hosts one agent: a separate Python process locally and a separate container in the reference Linux deployment, with distinct identity and state scope. |
| A26 | A temporary obstacle places a goal in a recorded blocked state with a reason, supports bounded reassessment when relevant conditions change, and is distinguished from definitive failure. |
| A27 | Clearing a temporary blocker can automatically resume a goal only after current checks pass; explicitly suspended goals require owner resumption and cancelled goals stay stopped. |
| A28 | Goal suspension stops new plan dispatch while valid accepted work may finish; goal cancellation propagates requests through unfinished delegated work and preserves confirmed, already-finished, and uncertain outcomes without assuming rollback. |
| A29 | Delegated descendants cannot independently extend parent deadlines or reset the shared work allowance; tighter receiver limits remain enforced, and deadline expiry is distinguished from confirmed stopping. |
| A30 | A matching require-approval rule takes precedence over allow, while deny still prevails; a valid operation grant satisfies only its approval requirement and does not bypass other checks. |
| A31 | Retries, plan revisions, and new events preserve cumulative budget accounting; standing-goal renewal occurs only under configured owner policy, separately from concurrency-slot release. |
| A32 | Goal achievement follows declared owner-approved satisfaction criteria rather than plan-task completion alone; standing goals remain active while reporting satisfaction, and missing evidence does not produce a success claim. |

Security verification must also cover malformed/oversized content, forbidden outbound destinations, attempts to gain authority through peer text or custom checks, and bounded resource consumption. The concrete threat-test profile remains to be reviewed alongside the engineering controls.

There is no existing application or test suite. Targeted lower-level tests may supplement end-to-end checks where they verify meaningful policy, planning, concurrency, or persistence behaviour. Use formatting, linting, and static type checks as required by the implementation rules.

## Outside the initial scope

- Counteroffers and negotiation are a planned future capability. First-version acceptance/decline contracts must leave a deliberate extension point; exact negotiable terms and negotiation lifecycle require a later spec.
- Shared network-wide reputation scoring is deferred for evaluation, rather than promised as a later feature.
- Natural-language goal interpretation is not initially required. Language-model capabilities and externally supplied behaviour remain supported through the common contracts.
- A framework web dashboard, broker integrations, automatic priority preemption, additional language SDKs, and SQLite support are not initial deliverables.
- Multi-network membership for one agent, automatic cross-network discovery/collaboration, and hosting multiple agents in one runtime instance are outside the agreed initial model.
- Automatic installation or execution of peer-supplied code is not part of normal collaboration. Any future arbitrary-code execution capability needs an explicit security design.

Blockchain has not been selected or made a requirement. Python, PostgreSQL, and Keycloak are the current reference implementation choices; particular libraries, supported versions, and deployment capacity remain undecided.

## Open decisions before implementation readiness

These items require concrete design and review. They must not be silently filled in while implementing an uncertain requirement.

| ID | Decision group | What remains unresolved |
| --- | --- | --- |
| Q1 | Goal, plan, task, and event contracts | Concrete schemas and IDs for the agreed definitions, including satisfaction/terminal-failure checks; ownership/version binding; exact state transitions, relevant unblock triggers and deadline/expiry behaviour; method conditions, bounded search and dataflow; event correlation, ordering, expiry, and atomic work creation; contract-update races and in-flight work when a goal becomes satisfied. |
| Q2 | Execution and recovery | Handler/extension isolation; safe interruption points; accounting and enforcement of agreed inherited deadlines/shared work allowances across delegation; timing and outcome aggregation for the agreed cancellation cascade; expiry during execution; uncertain-result reconciliation; operation/task/attempt identity and deduplication scope/retention. |
| Q3 | Identity, membership, and administration | OAuth flows/token profile; user and service identities mapped to owner/agent/network; issuer/audience/scopes; key lifecycle and replay protection; both-counterparty membership verification and race windows; suspension/reinstatement timing; identity-service outage behaviour. |
| Q4 | Policy, approvals, and planning limits | Configuration format/schema; Python extension limits; policy and method approval/versioning; approval expiry/replay/consumption/revocation; priority fairness, work-budget units, and the precise schedule/accounting for explicitly configured standing-goal renewal. Decision precedence and the no-implicit-budget-reset rule are agreed. |
| Q5 | Knowledge, artifacts, and retention | Observation schemas, provenance, freshness and conflicting facts; result-validation evidence and failures; local performance metrics; large-artifact transfer/storage; default retention, derived data, active-task expiry, expired-result retrieval, backups and deletion confirmation. |
| Q6 | Implementation and operations | Supported Python/PostgreSQL/Keycloak versions and libraries; API/CLI schemas; migrations and pooling; physical database/credential topology; container networking, filesystem/resource restrictions, secrets, readiness and diagnostics; backup/restore procedures. |
| Q7 | Validated workload and release checks | Reference hardware; active task/goal counts; event bursts; planning complexity and search budgets; payload sizes; latency/resource targets; exact fixtures and fault/security tests for the 50-agent profile; implementation milestones and release criteria. |

## References and working status

Terminology lives in [GLOSSARY.md](../../GLOSSARY.md), implementation rules in [AGENTS.md](../../AGENTS.md), and research/rationale/candidate safeguards in [design-notes.md](design-notes.md). The notes do not override this specification or resolve its open questions.

Starting documents:

- *Multi-agent Systems Approach to Industry 4.0: Enabling Collaboration Considering a Blockchain for Knowledge Representation* (user-supplied PDF).
- User-supplied dissertation, original filename `DM_PedroPinheiro_MEI_2020.pdf`.

The source PDFs are held separately from this repository.

This repository currently contains planning documents only. Continue resolving the open decisions and reviewing the acceptance criteria. Do not treat this draft as an approved implementation specification or begin implementation solely because the product scope has been consolidated.
