# Mycelial — Multi-Agent Framework: v0.1 specification

Status: Implementation-ready specification v0.1. Q1–Q7 design decisions are closed. Application implementation and release qualification are pending.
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
| Agent runtime | Host one agent; expose its API; coordinate goals, plans, tasks and isolated workers; enforce policies; persist state and knowledge. |
| Network service | Maintain approved membership and the capability directory under one network administrator. |
| Management API and CLI | Provide authenticated, role-scoped control of membership, goals, tasks, approvals, and diagnostics. |
| Reference deployment | Trusted-development Python processes and restricted Linux containers with task workers, using PostgreSQL and Keycloak. |

Each runtime instance hosts one agent. Locally, each agent runs in its own Python process. In the reference Linux deployment, each agent has its own container. Owners may launch multiple instances and may run all participants themselves or collaborate across separately controlled infrastructure.

Under the approved Q2 design, the Linux security profile adds fresh restricted
task-worker containers outside the main runtime. The local process profile supports
trusted development and functional examples; it is not an equivalent host sandbox.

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

Database nodes show ownership boundaries. Q6 selects a private database and unique runtime credentials per agent, separate network/Keycloak databases and independently controlled owner clusters. One owner can share a PostgreSQL server across its own agents.

## Required behaviour

The requirements below record the agreed behaviour. The completed Q1–Q7 designs and their versioned artifacts define mechanisms, defaults and release checks. Implementation must preserve their security and lifecycle invariants.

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
| Decision metadata schema | Metadata permitted for deciding whether to accept before full input transfer. |
| Output schema | Successful-result structure. |
| Supported constraints | Limits or conditions relevant to using the capability. |
| Retry safety | Safe to repeat, safe under stated conditions, or no automatic repetition. |
| Description | Human-readable account of the capability. |
| `lastUpdatedAt` | When the published definition last changed. |

- **C1:** Require explicit input/output and decision-metadata schemas for programmed, language-model, and hybrid implementations. The approved Q1 design defines their wire representation and exact immutable contract identity.
- **C2:** Apply capability updates only to new requests. Accepted tasks retain the exact contract accepted, or an immutable reference to it.
- **C3:** Keeping an accepted contract does not preserve revoked permissions or membership. Updates and security revocation are separate controls.
- **C4:** Use controlled capability upgrades initially. On the affected agent, stop accepting new tasks for the capability, let already accepted tasks finish under their original contract or confirm their cancellation, then replace the implementation and resume accepting requests. Do not silently switch accepted work to the updated implementation. Security revocation and suspension take precedence over finishing work for an upgrade. Concurrently serving old and new implementations is not an initial requirement; other agents offering the capability may remain available.
- **C5:** Each work request identifies the exact capability contract it expects. Accept only if the provider can honour that contract; otherwise decline with a clear contract-unavailable or mismatch reason. Neither participant may silently substitute a different contract. After a decline, the requester may rediscover available contracts and submit a new request only within its current permissions and remaining limits.

The timestamp does not establish availability, compatibility, truthful implementation, or correctness. Under the approved Q1 design, the provider sets the definition update time and the directory separately records publication receipt; exact version and canonical content digest identify the immutable contract. The completed Q6 design defines deployment/recovery and shared-dependency draining procedures.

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
- **T10:** Withdraw unanswered work requests when a goal is suspended or its pursuit ends in achievement, failure, cancellation, or expiry. A recipient that processes withdrawal before accepting closes the request without starting a task. If it has already accepted, achievement or goal suspension alone permits valid accepted work to finish, while failure, cancellation, and expiry request task cancellation. Track requested and confirmed withdrawal separately. An unreachable recipient or acceptance/withdrawal race leaves the actual outcome uncertain until reconciled; sending a withdrawal is not evidence that work never started.
- **T11:** Every work request carries an acceptance deadline, distinct from its work-completion deadline. Owner policy configures the acceptance window, which must not extend beyond the work deadline. A recipient must not accept a request after its acceptance deadline. Expiration of the acceptance window does not invalidate work already accepted in time. A missing or delayed reply leaves acceptance uncertain until reconciled; a replacement request remains subject to retry safety, current permissions, and existing limits rather than assuming the original request was declined or never started.
- **T12:** Default to sending only the minimum owner-authorised metadata needed for an acceptance decision, such as the operation, input format, and size. Transfer actual input after acceptance and a separate check of current disclosure permission; acceptance itself grants no data access. Owner policy may explicitly permit input directly in the initial request as an exception. Metadata and inline input remain disclosures subject to owner policy, and all transfers retain the applicable authentication, online membership, validation, and resource-limit checks. Apply this rule to general capability inputs, not only files or datasets.
- **T13:** An accepted task missing required input is visibly waiting for input and has an agreed input-delivery deadline, configurable through policy and no later than its work deadline. Capability execution starts only after required input is available and validated, with current authority and other execution checks still enforced. If required input is not received by the input-delivery deadline, expire the task before execution with a missing-input reason. Reject late input rather than automatically restarting the expired task.
- **T14:** Every accepted task has an agreed overall work-completion deadline, supplied by the requester or derived from owner policy when omitted. Waiting for input, approvals, and execution capacity consumes the same time window as execution. Retries and restarts of that work do not reset its deadline, and inherited parent deadlines remain binding. On expiry, stop dispatching further work for the task and request cancellation of unfinished execution and delegated work; preserve actual completion, confirmed cessation, and uncertain outcomes separately rather than claiming execution stopped. Standing goals may remain ongoing while generating individually bounded tasks.
- **T15:** Owners configure separate limits for pending and running tasks. Accepted work waiting for input, approval, or execution capacity counts against the bounded pending-task queue; executing work is subject to the running-task limit. A busy agent may accept work into the pending queue, but declines new work requests when that queue is full so the requester can seek another eligible participant. Queueing does not extend or reset the task's original completion deadline. Admission does not bypass any other policy, permission, or work-limit checks.
- **T16:** Schedule only ready tasks whose required inputs, approvals, and other execution prerequisites are satisfied. Use priority assigned by the executing agent's owner policy; requesters cannot grant themselves higher priority. Among equal-priority ready tasks, run the task that became ready first. Gradually raise waiting tasks' effective priority within owner-configured limits to reduce repeated postponement. Priority changes do not interrupt running tasks, override execution checks, or extend task deadlines. Owners retain control of scheduling on their own infrastructure.
- **T17:** Include a structured reason code with a work-request decline, such as busy, contract unavailable, or policy denied. A busy recipient may provide optional retry guidance. The requester first seeks another eligible participant as required by T1; any later retry still obeys its own policy, current permissions, deadlines, and remaining allowance. Retry guidance is advisory and cannot grant authority or extend limits. Explain refusal without exposing private policy details.

Retry-safety classifications describe declared operation behaviour: repeat-safe work, conditionally repeat-safe work such as supported deduplication using an operation identifier, or no automatic repetition. These declarations are not proof that a remote participant behaves honestly.

### Execution and recovery

- **X1:** Execute capabilities and developer extensions outside the main agent runtime. The Linux security profile uses fresh restricted workers, owner-approved handlers/profiles, bounded resources, and only job-scoped input/output. Workers receive no arbitrary host mounts, agent/database credentials, other tasks' data, or container-control access. The owner-controlled launcher is outside the agent's privilege boundary; the local Python-process profile remains for trusted development.
- **X2:** Route protected worker actions through the runtime-controlled interface. Recheck job/generation, applicable membership, policy, approvals, destinations, deadlines and limits. Decision-only extensions cannot request work actions. Persist exact action intent before external dispatch and record response/effect evidence separately. A lost or failed response does not establish absence of an external effect.
- **X3:** On cancellation, expiry or security withdrawal, block fresh affected work actions/delegation, request cooperative stopping, and use supervisor termination after a bounded grace period where required. Establish local stopping through trusted supervisor evidence. Keep delegated/external stopping uncertainty separate and perform no automatic rollback.
- **X4:** Reconcile interrupted jobs and external actions before continuation. Resume only from a validated compatible checkpoint with confirmed old-worker stopping/yielding and current authority. Repeated execution uses a new request/unit without extending the original deadline. A supported safe-repeat decision may permit another attempt under policy, while unsafe unresolved effects remain blocked. Another provider does not inherit a global exactly-once guarantee.
- **X5:** The original goal agent durably allocates a request unit against an exact binding before dispatch; issued units stay charged even after decline or failed/uncertain delivery. Repeated lookup of the same identity/content returns the same allocation. The addressed provider verifies/claims it online before acceptance; claiming and acceptance are separate outcomes. Scope valid accepted-task continuation narrowly after goal achievement/suspension, while failure, cancellation, expiry and security withdrawal block affected continuation.
- **X6:** Reserve pending return capacity before starting a task. Admission counts pending work plus return reservations; release local running capacity only after supervisor-confirmed stopping or safe yielding. Lost contact does not free capacity. Keep unknown remote execution in its shared outstanding-task reservation until reconciled. Preserve deadlines and cumulative allowances through every pause/recovery.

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
- **G11:** Suspending a goal stops dispatch of new plan steps and withdraws unanswered work requests, while already accepted tasks may finish under valid permissions and have their results recorded. Cancelling a goal ends its pursuit and requests cancellation of its unfinished tasks through delegated work; preserve confirmed stops, already-finished work, and uncertain outcomes separately. A cancelled goal does not establish that its tasks stopped, and cancellation does not undo completed external effects. This goal-level control does not relax network-agent suspension rules.
- **G12:** Retries, replanning, and new events do not reset cumulative work allowances. Finite goals use a cumulative allowance; standing goals renew allowances only under an explicit owner-configured policy. Releasing concurrency slots when tasks finish is separate from renewing a cumulative budget. Renewal does not reverse explicit suspension or cancellation.
- **G13:** Every goal definition declares owner-approved satisfaction criteria and may declare terminal-failure conditions. Finite goals finish when their satisfaction criteria pass. Standing goals remain active while reporting whether their desired state is currently satisfied. Completing plan tasks alone does not establish goal achievement. Missing evidence prompts information gathering or temporary blockage, not a success claim.
- **G14:** When a finite goal's satisfaction criteria pass, mark it achieved and stop dispatching new plan steps. Achievement does not automatically cancel already accepted tasks: they may finish within their accepted contracts, current permissions, deadlines, and remaining shared work allowance. Record late results without reopening the achieved goal or scheduling further goal work from those results. Expose outstanding task statuses separately, and retain authorised explicit task cancellation. This rule does not change the lifecycle of standing goals or relax security suspension and revocation controls.
- **G15:** When a finite goal reaches its deadline without confirmed achievement, mark it expired, separately from failed or cancelled, and stop dispatching new work. Request cancellation of its unfinished tasks, propagating through delegated work. Track confirmed cessation, already-finished work, and pending or uncertain stopping outcomes independently of the expired goal status. Deadline expiry is not proof that execution stopped and does not undo external effects. Preserve late results within retention limits without automatically changing the expired goal to achieved or restarting its pursuit.
- **G16:** Initially express a goal's work budget through separate work-request and plan-revision allowances, alongside the existing concurrency limits and deadlines. Each new work request consumes one request unit, including requests that are declined, requests for another attempt, and delegated requests. All delegated descendants share the original goal's request allowance rather than receiving fresh allowances. Retransmitting the same request after a lost reply does not consume another request unit or authorise another execution attempt. Each replanning attempt consumes one unit of the separate plan-revision allowance. Exhausting the request allowance prevents further new work requests for that goal; accepted work remains subject to its existing contracts, authority, deadlines, and other limits. Retries, delegation, and plan changes do not reset these counters; standing-goal renewal still requires the explicit policy in G12.
- **G17:** If a goal needs further work requests but its request allowance is exhausted, mark the goal blocked with that reason, notify its owner, and send no further work requests. The goal's authorised owner may explicitly increase the total allowance without resetting the amount already used. An increase does not change deadlines, grant permissions, or let delegated participants expand inherited limits. Reassessment and resumption remain subject to G10 and current constraints; increasing an allowance does not reactivate a terminal or explicitly suspended goal. Already accepted tasks may finish within their existing contracts, authority, deadlines, and other limits.
- **G18:** Initially, the agent responsible for the original goal maintains the durable shared request-allowance record. Every participant must obtain a request unit from that agent before sending a new work request for the goal, including delegated requests. Concurrent allocations must not spend the same remaining unit twice. If that agent is unreachable or the required allocation cannot be confirmed, wait rather than assume another unit is available. Already accepted tasks may continue within their existing constraints; new work requests still require allocation. Allocation does not grant execution or data-sharing permission. The network administrator remains responsible for membership rather than becoming the authority over goal work budgets.
- **G19:** On definitive goal failure, stop new plan dispatch, withdraw unanswered requests, and request cancellation of unfinished tasks. Preserve completed effects and actual or uncertain stopping outcomes independently of the failed goal lifecycle.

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
- **P6:** Use strict TOML normalised into the versioned policy schema, with typed bounded declarative conditions over trusted registered facts. Reject invalid/unknown fields and missing required facts. Activate exact immutable policy, method, handler and limits identities explicitly under owner authority; cosmetic formatting does not change the semantic digest.
- **P7:** Make ordinary operation approvals single-use. Bind each to exact action/context, recipient, canonical parameters/data and current policy identity. Atomically consume with durable action intent and a single dispatch claim; repeat submissions return ledger state rather than launch again. Failed or uncertain dispatch never refunds the grant.
- **P8:** Owner revocation and semantic policy changes invalidate unconsumed approvals. Recheck current authority and expiry before external I/O, including after queueing; consumed authority cannot silently be reused after a crash. Preserve already-dispatched effects and uncertainty separately.
- **P9:** Apply current security restrictions to fresh actions while preserving accepted contracts and deadlines. Capacity reductions drain existing reservations without discarding them or automatically interrupting running work. Lower budget ceilings prevent further spending without resetting cumulative usage.
- **P10:** Optional Python policy checks run only as approved bounded decision workers, with typed results and no protected action interface. Their errors/timeouts deny and cannot override explicit denial or mandatory security controls.

The [approved Q4 profile](../../docs/contracts/v1/reference-limits.json) supplies initial numeric defaults for work budgets, waits, capacity, retries, scheduling, identity freshness and resource limits. Owners may explicitly activate validated alternatives within mandatory constraints. These values are not benchmark results. Standing-goal renewal is disabled by default; an explicit interval policy tops each ceiling up to `max(currentCeiling, cumulativeUsed + targetRemaining)` without resetting usage, accumulating missed intervals, renewing suspended/terminal goals or widening tighter child constraints. The [Q4 design](../../docs/contracts/v1/policy-and-limits.md) defines approval transitions, renewal serialisation, and priority/readiness ordering.

### Identity and management

- **I1:** Integrate an established OAuth 2.0/OpenID Connect identity provider, with Keycloak as the reference self-hosted option. Give agents distinct service identities and keep human owner/administrator identities separate.
- **I2:** Use short-lived API access tokens. Validate the applicable access-token profile, trusted issuer, intended audience, expiry, and scopes; then perform online membership and owner-policy checks. An OIDC ID token is not an API access token.
- **I3:** Keep credentials and tokens in runtime credential handling, outside planner/model context and general knowledge stores.
- **I4:** Provide authenticated management APIs and a CLI using those APIs. Enforce caller roles for agent registration and membership administration; goal submission/inspection/suspension/withdrawal; task cancellation and status/results; approval review; and authorised records/diagnostics.
- **I5:** Make the same controls available programmatically through the SDK. A framework web dashboard is not required initially. Keycloak's own administration tooling is separate.
- **I6:** Separate the trusted network issuer from independently controlled owner-management issuers. Map exact issuer/subject/client identities to stored principals and owner/agent/network relationships. A network token or network-administrator role grants no private owner-management authority.
- **I7:** Use private-key client authentication for agents and require DPoP-bound short-lived tokens for the reference API profiles. Validate the complete token/proof profile, addressed resource and body identity bindings with established implementations. Reject bearer downgrade, proof replay and unavailable required replay storage; transport retries use fresh proofs with unchanged business request identities.
- **I8:** Human owner/admin CLI access uses browser authorization code with PKCE S256 and enforced MFA. Provision unattended owner automation separately with limited scopes; agent identities cannot promote themselves to management authority.
- **I9:** Maintain revisioned requested/approved/suspended/removed membership, one current administrator and explicit identity/key changes. Verify affected memberships live at protected exchange boundaries; authenticated suspension events and periodic reconciliation stop new affected actions once known. Document unavoidable in-flight cross-host races without claiming instantaneous global revocation.
- **I10:** Workers use expiring local sessions bound to their exact job, generation and context. Closing/replacing a job revokes its sessions; decision workers receive no protected work-action scope. The launcher/supervisor uses a separate narrow local identity.
- **I11:** Bound trusted public-key freshness and explicit rotation overlap independently of token lifetime. Known compromise/revocation blocks affected fresh operations. Required identity, membership or allocation authority loss pauses new affected actions without fabricating stopping; token leeway never extends business deadlines.

### Knowledge, validation, and performance history

- **K1:** Provide a persistent, agent-scoped knowledge-store abstraction with replaceable storage. Record observation sources and timestamps; respect owner access and disclosure policies.
- **K2:** Treat observations as recorded evidence, not authoritative external state. Request fresh information when needed. External systems remain responsible for their actual records, reservations, and valid updates.
- **K3:** Store typed immutable observation/provenance metadata separately from retained values. Freshness is distinct from retention; repeated receipt cannot make old evidence current. Use the Q5 fact-type freshness profile and source-time assessment.
- **K4:** Preserve conflicting current observations. Resolve decision views only through explicit owner-approved source precedence or new trusted evidence; otherwise record ambiguity and block dependent work rather than guess.
- **V1:** Support requester-controlled application validation hooks. The requesting owner's trusted checks determine validation; a provider's own success claim or passing validator is insufficient by itself.
- **V2:** Record provider completion, output-schema conformance, and application-specific validation separately. Preserve an explicit unverified outcome when no suitable correctness check exists. A passing check establishes what that check tested, not universal correctness.
- **V3:** For a goal still being pursued, a result that fails requester-controlled validation cannot satisfy plan dependencies requiring that validation to pass. Preserve the provider-reported execution outcome and the failed validation with its reason separately. The planner may retry or select another eligible participant only under current permissions, retry safety, deadlines, and remaining work limits. A failed result does not by itself fail the whole goal: pursue permitted recovery, report a temporary blocker, or report definitive failure as appropriate. This does not reopen a terminal goal when late results arrive.
- **V4:** Distinguish a validator execution error from a check that ran and rejected the result. If a validator crashes or cannot finish, record the validation error and leave the result unverified rather than declaring it incorrect. Do not dispatch dependent steps that require successful validation while that result remains unverified.
- **V5:** Pin requester-approved validator, criteria, contract and result/evidence identities. Apply the Q5 bounded attempt/resource profile; retain each outcome/error without repeatedly rerunning genuine rejection until success or changing pinned criteria silently.
- **R1:** Collect capability-specific performance records and support optional, replaceable reputation-based selection among otherwise eligible participants. Reputation cannot grant authority, bypass isolation, or compensate for a security restriction.
- **R2:** Keep a shared network-wide reputation score outside the initial dependency set and defer it for later evaluation.
- **R3:** Use Q5 local capability/contract-specific performance samples, separate unverified/unknown and attributed outcomes, and default eligible-candidate rotation. Optional approved bounded rankers cannot change eligibility or security; lack of history alone does not exclude a participant.

### Persistence, outages, and retention

- **O1:** Use PostgreSQL initially for runtime state, approvals, knowledge, and network-service records under their respective ownership boundaries. Keep storage interfaces replaceable.
- **O2:** During a network-service outage, continue already-authorised local work only while permissions remain valid. Pause new collaborations until membership/permissions can be verified; wait for unavailable fresh authority. Preserve progress and reconcile uncertain outcomes after recovery.
- **O3:** During runtime-storage loss, stop accepting unrecordable work and pause actions whose required state cannot be persisted. Acknowledge acceptance/completion only after required records are durable. Reconcile uncertain external effects before retrying after recovery.
- **D1:** Provide separate owner-configurable retention for task inputs/results, knowledge/observations, and audit/task-history metadata. Payload expiry need not erase the minimal task record, which has its own retention period.
- **D2:** Compliant recipients honour the original owner's retention limit for shared data; their local policy may require earlier deletion. Restart durability applies within retention limits, not indefinitely.
- **D3:** Before each additional peer recipient, require online original-data-authority disclosure decisions/claims bound to exact broker action, transfer, origins, sender/recipient, content digest, purpose and expiry. A sender assertion or unsigned portable record is insufficient; unavailable authority pauses affected disclosure.
- **D4:** Store large content on private agent-owned volumes behind authenticated bounded streaming APIs. Reserve quota, stage inaccessible partial objects, verify length/digest and persist the manifest before exposing content. Do not fetch peer-selected URLs or interpret artifact IDs as paths.
- **D5:** Apply Q5 absolute retention and inherited earlier expiry to shared/derived content. Expiry blocks fresh access/use even during work; preserve minimal safety/accounting markers separately. Authorised retained results can remain readable for expired tasks without reopening them.
- **D6:** Back up encrypted control records by default, excluding raw payload/value tables and artifacts. Payload backups need explicit retention-compatible original-owner policy. Deletion reports distinguish local, backup and remote states; restore cannot revive expired authority, reset usage or infer non-execution from missing records.
- **O4:** Use Q6 separate per-agent/network/identity databases and credentials, least-privilege runtime roles, explicit migrators, bounded ordinary/control pools and transactional locks/unique constraints. Workers have no database/identity secrets.
- **O5:** Qualify the selected Q6 interpreter/server/library lines with one exact available hash-locked dependency set and pinned images. Separate build reproducibility from actual integration/security qualification; never silently downgrade security to make resolution succeed.
- **O6:** Run one fenced coordinator per agent with durable inbox/outbox, bounded wake-up/scheduling, current job generations and supervisor-enforced stopping. Lost process/notification/leadership cannot grant fresh authority or discard uncertainty.
- **O7:** Follow Q6 controlled migrations, dependent-capability draining, protected bootstrap/key/admin recovery and control-only backup/restore procedures. Quarantine stale/missing ledgers or deletion evidence before resuming affected operations.

### Public interfaces and qualification

- **H1:** Implement the versioned Q6 OpenAPI and shared typed SDK/CLI contracts with separate audiences, role/relationship checks, body/path identity binding, idempotent command IDs, expected revisions and safe errors. Durable receipt, acceptance and execution remain distinct.
- **H2:** Bound ingress, parsing, pagination, pools, streams, logs and unauthenticated traffic under Q4–Q6 profiles. Reserve control capacity and perform expensive/custom processing outside the control runtime; no arbitrary received code or credential-bearing context reaches workers/models.
- **F1:** Ship the Q7 synthetic CSV-profiling and general byte-checksum capabilities through unchanged core collaboration interfaces, with exact schemas, immutable contracts, independent validators and SDK/CLI examples.
- **F2:** Measure the Q7 50-agent workload, resource/latency targets and soak profile on recorded reference hardware before claiming capacity; registration alone is insufficient.
- **F3:** Release the private v0.1 preview only after the mapped correctness, fault, security, isolation, upgrade/restore and performance gates pass. The present specification and documentary checks do not assert an implemented or production-ready framework.

## Security obligations and limits

Security is part of the initial design and verification, including malicious or compromised approved agents, hostile content, disruption, and attacks on other owners' infrastructure. Follow the implementation rules in [AGENTS.md](../../AGENTS.md).

Receiving services must enforce their own authentication, authorisation, validation, least privilege, and resource limits. Protect runtime state, credentials, owner infrastructure, the directory, and administrator operations. A remote claim that checks were performed is insufficient.

Network membership establishes admission, not honest intent. Reputation and successful past work do not establish safety. A malicious host can modify its implementation; compliant peers must protect their own boundaries.

The completed Q2–Q7 designs specify parsing/payload limits, worker/container isolation, filesystem/outbound restrictions, credential rotation/replay protection, bounded delegation/retries, logging, dependency management and protection against peer content changing authority. Their required adversarial tests define tested bounds; they do not promise prevention of every attack. [Design notes](design-notes.md) remain non-authoritative rationale.

No protocol can force an external host to shut down or delete already received data. Live membership checks do not instantaneously stop every operation that already passed a check. A local database transaction does not make a remote external effect atomic. Process separation alone is not a security sandbox. The container profile requires explicit restrictions and validation.

## Reference applications and scale

Start with a small, synthetic dataset whose owner permits disclosure to a selected participant. The reference flow discovers a profiling capability, requests work, accepts/declines, shares permitted data, retrieves a structured result, validates where appropriate, and records outcomes. Enable policy-controlled retries for this scenario.

The Q7 reference applications are `profile.csv` and `checksum.bytes`, with [exact contracts and deterministic fixtures](../../docs/contracts/v1/reference-applications.json). Their domain-specific parsing and validation stay outside the framework core.

Incident response and warehouse inventory remain larger design probes, not promised production integrations. Their domain knowledge, authoritative-system adapters, physical/operational controls, and correctness checks belong to applications.

The agreed initial validation target is **50 registered agents per network**, primarily event-driven, mostly waiting or monitoring with a subset executing at a time. This is neither a measured capacity claim nor a hard-coded protocol ceiling. Functional examples may use fewer participants.

[Q7 workload and release gates](workload-and-release.md) define active task/goal counts, sustained/burst rates, planning complexity, payloads, reference hardware, latency/resource targets and measured release evidence. These gates are pending runtime implementation.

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
| A33 | A finite goal becomes achieved while another accepted task remains running. No new plan steps are dispatched and achievement alone sends no cancellation request. Valid accepted work remains constrained by its contract, current permissions, deadline, and shared allowance. The owner can inspect and explicitly cancel outstanding tasks; late results are recorded without reopening the goal or scheduling further goal work. |
| A34 | A finite goal reaches its deadline without confirmed achievement and becomes expired, separately from failed or cancelled. No new goal work is dispatched. Cancellation is requested for unfinished tasks and their delegated work, while their actual completion and stopping outcomes remain independently visible. Late results are retained according to policy without automatically making the goal achieved or resuming pursuit, including when cessation cannot be confirmed. |
| A35 | Achievement or expiry triggers withdrawal of requests awaiting acceptance. A recipient processing withdrawal before acceptance closes the request without starting work; an already accepted task instead follows G14 or G15 as appropriate. Delayed acceptance replies, crossed acceptance/withdrawal messages, and recipient unavailability preserve actual or uncertain outcomes rather than falsely confirming that no task started. |
| A36 | A request includes a policy-configured acceptance deadline distinct from, and no later than, its work deadline. A recipient rejects late acceptance, including for delayed delivery. Work accepted in time retains its agreed execution deadline. Loss or delay of the acceptance reply preserves uncertainty and does not authorise an unsafe replacement request. |
| A37 | A provider reports completion but requester-controlled result validation fails. Both outcomes and the validation reason remain separately visible, and plan steps requiring that check to pass are not dispatched. Permitted recovery obeys retry safety, permissions, deadlines, and remaining budgets; the goal is not automatically declared achieved or failed solely from the provider completion or validation failure. |
| A38 | A requester-controlled validator crashes or cannot finish. The result remains unverified with a recorded validation error, distinct from a rejected result. Plan steps requiring successful validation remain blocked; a validator error does not establish that provider work was incorrect. |
| A39 | During a controlled capability upgrade, the affected agent stops accepting new tasks for that capability while accepted tasks retain their original execution and contract. Replacement occurs only after those tasks finish or cancellation is confirmed, then acceptance resumes. A security suspension or revocation during this process remains enforceable and is not postponed to finish the upgrade. Other agents offering the capability are not required to stop. |
| A40 | A request identifies the exact discovered capability contract. If an upgrade makes that contract unavailable before acceptance, the provider declines with a clear reason and does not silently execute another contract. Rediscovery and a new request remain constrained by the requester's current permissions and remaining limits. A provider able to honour the requested contract can accept it without changing the agreed terms. |
| A41 | By default, a recipient receives only permitted decision metadata before acceptance; actual input is transferred afterward only if current disclosure permission allows it. Acceptance without that permission cannot release input. An explicit owner-policy permission can allow input in the initial request; absent that permission, inline input is not disclosed. The same rules apply to file and non-file capability inputs. |
| A42 | An accepted task awaiting required input exposes that state and its policy-configured input-delivery deadline, bounded by its work deadline. The capability does not execute before required input is available and validated. If required input is missing at the delivery deadline, the task expires without execution and records why. Late input is rejected and cannot reactivate that task. |
| A43 | Every accepted task has a concrete overall completion deadline, whether supplied explicitly or derived from owner policy. Input, approval, and capacity waits consume that same window; retries and restarts do not refresh it. At expiry, no further task work is dispatched and cancellation is requested where execution remains unfinished, with actual and uncertain stopping outcomes exposed separately. Tasks generated by standing goals obey the same rule. |
| A44 | With all execution slots busy, an agent can accept work only within its configured pending-task limit. Waiting for input, approval, or execution capacity counts toward that limit. A full pending queue causes new work requests to be declined, including under concurrent arrival, rather than exceeding capacity. Running work stays within its separate limit, and queued tasks retain their original deadlines. |
| A45 | When capacity becomes available, the scheduler considers ready tasks and skips work with unmet prerequisites. Owner policy controls priority, and a requester-supplied priority cannot override it. Equal-priority tasks run in readiness order; waiting tasks receive only the configured priority increases. Priority changes do not interrupt running work, bypass current checks, or reset deadlines. |
| A46 | New work requests, including declined requests, retries requesting another attempt, and delegated requests, consume the goal's shared request allowance. Retransmission of the same request after a lost reply does not consume a second request unit or create another execution attempt. No new work requests are dispatched after the allowance is exhausted. Replanning attempts consume a separate revision allowance; concurrency, deadlines, and the no-implicit-budget-reset rule remain independently enforced. |
| A47 | A goal needing another request is blocked when its request allowance is exhausted; the owner is notified and no additional request is sent. If five requests have been used and the authorised owner increases the total allowance from five to eight, usage remains five and three requests become available. Current permissions, deadlines, and other blockers are rechecked before resumption. An increase cannot bypass inherited limits or reactivate a terminal or explicitly suspended goal. Accepted tasks retain their existing constraints. |
| A48 | With one request unit remaining, two participants concurrently seeking allocations from the original goal's agent cannot both spend it. No participant sends a new work request without a confirmed allocation. If the goal's agent is unreachable, new allocations wait while valid accepted work may continue within existing constraints. Recovery preserves the shared record and the G16 rule against charging retransmission as new work; allocation alone cannot bypass permissions. |
| A49 | Work-request declines expose structured reason codes distinguishing busy, unavailable contract, and policy refusal without disclosing private policy details. A busy recipient can suggest when to retry; the requester still tries another eligible participant first and cannot use the suggestion to bypass its policy, permissions, deadline, or shared allowance. |
| A50 | A definitively failed goal stops new plan dispatch, withdraws unanswered requests, and requests cancellation of unfinished tasks. Completed effects and uncertain child stopping remain visible rather than being erased by the failed lifecycle. |
| A51 | Goal suspension withdraws unanswered requests without automatically cancelling accepted tasks. A goal cancellation ends pursuit while task cancellation remains pending until stopping is confirmed; neither a goal status nor a delayed reply fabricates task cessation. |
| A52 | Linux workers execute only owner-approved bounded jobs, cannot access unrelated task data or agent/database/container-control credentials, and cannot choose arbitrary launch profiles. Local-process functional tests do not claim the same host isolation. |
| A53 | The protected action interface rejects stale jobs, invalid authority/approvals, prohibited destinations and expired work; decision-only extensions cannot issue work actions. Action intent is durable before dispatch, and failed/lost responses preserve uncertain effects. |
| A54 | Cancellation/expiry blocks new affected operations and invokes bounded stopping. Supervisor-confirmed local stopping can release local capacity, while unreachable delegated work and external effects remain separately uncertain. |
| A55 | A restart reconciles the original job/action identity rather than blindly launching or replaying. Checkpoint continuation requires validated state and confirmed local stopping/yielding; another execution attempt needs a new request/unit, current safety/authority checks and the original deadline. |
| A56 | Concurrent/repeated allocation and claim requests cannot overspend or repurpose a unit. Lost replies return the same charged record; a claim does not fabricate acceptance. Failed/uncertain delivery does not refund usage. Only valid accepted-task continuation may receive new units after goal achievement/suspension. |
| A57 | A running task can safely return to its reserved pending place without overflowing the queue. Starting/lost work retains its running reservation until local supervisor evidence permits release; timed-out unknown remote work retains its shared reservation until reconciled. |
| A58 | Tokens with wrong issuer, audience, token purpose, client mapping, proof/key binding or addressed identity are rejected. An agent token cannot manage owner records even if a body or extra claim alleges an owner role. |
| A59 | Missing/replayed DPoP proofs and unavailable required replay storage deny protected calls. A fresh valid proof on an identical business retry preserves task/request deduplication and allocation accounting. |
| A60 | Human CLI login enforces browser PKCE and the configured MFA assurance flow. Missing assurance denies management access; owner automation is independently registered with limited rights. |
| A61 | A suspended member's valid unexpired token does not permit affected work. Stale membership events cannot reinstate authority; live reinstatement does not revive expired approvals, terminal work or explicitly suspended goals. In-flight races remain observable. |
| A62 | A replaced worker's old session cannot act on the new job generation. Decision workers cannot obtain action scope; knowing a job ID grants no authority. |
| A63 | Issuer/client/proof rotation preserves authorised identity bindings. Known key compromise blocks fresh affected calls, unknown keys trigger only bounded trusted refresh, and required authority outages preserve uncertain outcomes rather than granting cached membership permission. |
| A64 | Invalid/unknown TOML settings, duplicate declarations, type coercion and unsupported executable policy constructs are rejected before activation. Only explicitly owner-activated immutable identities govern policy/method/handler use; comments do not create a new semantic version. |
| A65 | Denial and required-check failure prevail over allow/approval. Missing required facts cannot become permission through negation. A grant without an applicable policy permission path does not authorise work. |
| A66 | Concurrent attempts cannot consume one approval twice. Changed recipient/data/intent/policy, expiry or revocation blocks fresh dispatch. A crash or lost dispatch reply preserves spent authority and uncertain effects; duplicate local action submission does not execute again. |
| A67 | Default deadlines and limits match the approved reference profile. Tighter inherited constraints win; new request IDs, provider changes, restart or replanning cannot reset operation-level retry/provider counters or existing deadlines. |
| A68 | Ready tasks use owner-controlled bounded priority increases, then readiness time and stable task ID. Blockage/downtime does not earn waiting credit; restart preserves earned credit and order. No priority update preempts running work. |
| A69 | Standing-goal renewal requires explicit policy and root-authority serialisation. It preserves cumulative usage/manual increases, processes only the latest due interval after downtime, cannot duplicate a top-up, and cannot resume suspended or terminal goals. |
| A70 | Lower desired capacity drains committed reservations without hiding uncertainty or erasing usage. Busy capability/decision work cannot consume the reserved control-processing capacity needed for cancellation, revocation and management. |

| A71 | Typed observations retain provenance and separate freshness/retention. Re-receipt cannot refresh old evidence; conflicting facts block dependent decisions unless an approved precedence rule or fresh trusted evidence resolves them. |
| A72 | Concurrent/partial artifact transfers obey quota, byte/time bounds and digest identity; no content becomes available before durable verified commit, and paths/URLs cannot select host resources. |
| A73 | Delegated disclosure verifies each original authority online for the exact action/content/recipient/purpose. Wrong claims, changed origins, revoked/expired decisions or authority loss prevent transfer, including affected active streams once known. |
| A74 | Validation pins result/criteria/validator identity and respects evidence expiry and attempt bounds. Execution errors remain unverified; a changed check cannot silently reinterpret an already pinned dependency. |
| A75 | Local performance samples deduplicate transport retries and separate decline, attribution and uncertainty. Default selection rotates eligible candidates; neither high scores nor missing history overrides eligibility/security. |
| A76 | Shared/derived content retains the earliest applicable expiry; running work does not extend it. Still-retained results for expired tasks are labelled correctly; deleted content returns an expired-content outcome without inventing non-acceptance. |
| A77 | Control-only backups exclude raw payload/knowledge/error values. Cleanup reports do not claim verified remote erasure; stale restore/missing payload/ledger/deletion evidence blocks unsafe authority or dispatch. |
| A78 | Per-agent/network/IdP credentials and bounded ordinary/control database pools prevent cross-owner access. Runtime roles cannot migrate schemas, worker credentials cannot read DBs, and concurrent durable state changes preserve locks/revisions. |
| A79 | Restricted Linux jobs use only installed profiles and authenticated job-scoped channels with effective CPU/memory/PID/filesystem/network limits. Unsupported confinement fails readiness; local-process mode makes no equivalent host-isolation claim. |
| A80 | SDK/API/CLI agree on typed requests, pagination, safe errors and role-scoped commands. Duplicate/changed command IDs and stale revisions behave consistently; receipt/cancellation request never masquerades as execution/stopping. |
| A81 | Real reference identity integration enforces the selected OAuth/DPoP/MFA profiles, short fresh client assertions, typed JOSE keys and legacy-JOSE import prohibition. A generic bearer/JWT client is not accepted as DPoP conformance. |
| A82 | Controlled upgrade covers shared handler/image dependencies and retains accepted contracts. Migration/backup/admin recovery is explicit, fenced and audited; rollback/restore cannot erase later effects or reset uncertain accounting. |
| A83 | Both exact Q7 reference capabilities pass their independent expected-output checks through SDK/CLI, across separately controlled owners, without dataset-specific core changes. |
| A84 | All three measured 50-agent runs and the two-hour soak meet the documented Q7 latency/resource/error/backlog gates with reproducible manifests; errors, timeouts and legitimate blockers remain visible. |
| A85 | The private release has an available secure dependency/image lock, complete requirement/test mapping, passing correctness/fault/security/restore/workload evidence and no unresolved exploitable critical/high findings. Specification checks alone cannot satisfy this gate. |

Security verification must also cover malformed/oversized content, forbidden outbound destinations, attempts to gain authority through peer text or custom checks, and bounded resource consumption. The concrete required fault/adversarial profile is defined in Q7 and remains to be executed against the implementation.

There is no application runtime or runtime test suite yet. Offline contract-document checks exist under `docs/contracts/v1/`. Targeted lower-level tests may supplement future end-to-end checks where they verify meaningful policy, planning, concurrency, or persistence behaviour. Use formatting, linting, and static type checks as required by the implementation rules.

## Outside the initial scope

- Counteroffers and negotiation are a planned future capability. First-version acceptance/decline contracts must leave a deliberate extension point; exact negotiable terms and negotiation lifecycle require a later spec.
- Shared network-wide reputation scoring is deferred for evaluation, rather than promised as a later feature.
- Natural-language goal interpretation is not initially required. Language-model capabilities and externally supplied behaviour remain supported through the common contracts.
- A framework web dashboard, broker integrations, automatic priority preemption, additional language SDKs, and SQLite support are not initial deliverables.
- Multi-network membership for one agent, automatic cross-network discovery/collaboration, and hosting multiple agents in one runtime instance are outside the agreed initial model.
- Automatic installation or execution of peer-supplied code is not part of normal collaboration. Any future arbitrary-code execution capability needs an explicit security design.

Blockchain is not a v0.1 dependency. Q6 selects supported interpreter/server/library lines and Q7 selects the workload and release criteria. Public publication/licensing, hosted operation, additional platforms and production domain integrations remain outside this private-preview scope.

## Design completion and implementation entry

All seven design packages are closed. No blocking product/technical decision
remains for this v0.1 implementation baseline. The user approved Q1–Q5 and
authorised adoption of recommended Q6/Q7 choices without further approval on
2026-11-05. Routine internal choices may follow this baseline; material requirement
changes still need an explicit spec change, and implementation uncertainty follows
the repository's guidance rule.

| Package | Completed design | Reviewable artifacts |
| --- | --- | --- |
| Q1 | [Contracts and state](contracts-and-states-proposal.md) | Versioned schemas, fingerprints, lifecycle/permission/ordering rules and examples. |
| Q2 | [Execution and recovery](execution-and-recovery-proposal.md) | Worker/action boundary, allocations, checkpoints, stopping and capacity invariants. |
| Q3 | [Identity and membership](identity-and-membership-proposal.md) | Principal/trust/token profiles, roles, memberships, worker sessions and key lifecycle. |
| Q4 | [Policies and limits](policy-and-limits-proposal.md) | Immutable activation, single-use approval, numeric defaults, scheduling and renewal. |
| Q5 | [Knowledge and retention](knowledge-and-retention-proposal.md) | Provenance/freshness, artifacts, validators, local performance, retention/deletion and backups. |
| Q6 | [Implementation and operations](implementation-and-operations.md) | Selected stack, API/CLI, original-owner disclosure protocol, topology, isolation, migrations and recovery. |
| Q7 | [Workload and release](workload-and-release.md) | Exact reference applications, hardware/workload/latency targets, fault/security gates and milestones. |

[Contract artifacts and verification](../../docs/contracts/v1/README.md),
[implementation map](map.md), [traceability](traceability.json), and
[readiness record](readiness.json) form the implementation handoff. Every
requirement and acceptance check maps to a planned release-test family. All
application milestones and release tests remain pending; design closure is not
runtime evidence or an instruction to deploy/start implementation in this pass.

## References and working status

Terminology lives in [GLOSSARY.md](../../GLOSSARY.md), implementation rules in [AGENTS.md](../../AGENTS.md), and research/rationale/candidate safeguards in [design-notes.md](design-notes.md). The notes do not override this specification or resolve its open questions.

Starting documents:

- *Multi-agent Systems Approach to Industry 4.0: Enabling Collaboration Considering a Blockchain for Knowledge Representation* (user-supplied PDF).
- User-supplied dissertation, original filename `DM_PedroPinheiro_MEI_2020.pdf`.

The source PDFs are held separately from this repository.

This repository contains the implementation-ready specification, schemas, synthetic fixtures and offline design verifiers. No application runtime or release has been implemented. The next implementation work is sequenced in the local map; production readiness requires the Q7 evidence, not this specification status.
