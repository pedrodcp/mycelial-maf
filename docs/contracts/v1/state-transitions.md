# States, transitions, and permissions

Design status: Q1 approved. Updated: 2026-11-05.

These tables are normative design rules alongside the [schema bundle](protocol.schema.json).
They are not an implemented state machine. Named guards must be established by
trusted execution code, never accepted as booleans supplied by a peer.

## Transition rules

An action not listed for a state is denied or returns the existing decision on
an authorised idempotent lookup. It does not silently reopen work. Failed
guards leave the relevant state unchanged, except that due expiry and required
security handling are recorded independently. Process due expiry before new
work-authorising transitions. Late cancellation requests can still seek stopping
without rewriting an already expired/completed goal or task.

| ID | Record | From | Event | To | Required guards | Effects |
| --- | --- | --- | --- | --- | --- | --- |
| R01 | request | pending | accept | accepted | authenticated, authorised, membership_current, contract_exact, admission_open, pending_capacity, unit_verified, before_acceptance_deadline | Persist request decision, accepted terms and task identity together before acknowledgement. |
| R02 | request | pending, absent | withdraw | withdrawn | authenticated, authorised | Persist closure; delayed delivery cannot start work. |
| R03 | request | accepted | withdraw | accepted | authenticated, authorised | Return existing task reference; do not fabricate an unaccepted request. |
| R04 | request | pending | decline | declined | authenticated | Persist safe refusal reason; no task is created. |
| R05 | request | pending | acceptance_deadline | expired | deadline_reached | Close pending acceptance; requester still needs the provider decision to resolve a missing reply. |
| R06 | request | accepted, declined, withdrawn, expired | redeliver | unchanged | authenticated, authorised, same_request_content | Return stored decision after current access checks; never create another task. |
| T01 | task_progress | waiting | prerequisites_ready | ready | inputs_valid, approvals_valid, authorised, before_work_deadline | Persist readyAt and readiness order. |
| T02 | task_progress | ready | start | running | authenticated, authorised, membership_current, inputs_valid, approvals_valid, running_capacity, no_stop_request, before_work_deadline | Recheck execution boundaries; obtain a running slot. |
| T03 | task_progress | waiting, ready, running | interrupted | recovering | Local observation; no new authority | Preserve records and uncertain effects; do not replay automatically. |
| T04 | task_progress | recovering | reconcile | waiting | reconciled_safe, authorised, before_work_deadline | Reevaluate prerequisites under the original terms. |
| T05 | task | open | complete | completed | authenticated, completion_reported, before_work_deadline | Record provider completion independently of validation. |
| T06 | task | open | fail | failed | definitive_failure | Preserve failure reason and any uncertain external effects. |
| T07 | task | open | expire | expired | deadline_reached | Stop new work; request cancellation where execution/delegation may remain unfinished. |
| T08 | task | open | confirm_cancel | cancelled | authenticated, cessation_confirmed, not_already_completed | Preserve actual stop evidence; completion racing first remains completed. |
| T09 | task | expired | late_observation | expired | authenticated | Record actual completion/stopping evidence or result; never reopen expired work. |
| T10 | task | completed, failed, cancelled | late_observation | unchanged | authenticated | Preserve terminal lifecycle; update permitted observations and validation evidence independently. |
| T11 | task | open | request_cancel | open | authenticated, authorised | Record cancellation request and propagate to unfinished children; do not claim stopping is confirmed. |
| T12 | task_progress | waiting, ready | prerequisite_lost | waiting | prerequisites_unmet | Record blockers and prevent execution until current checks pass. |
| T13 | task_progress | running | security_stop | recovering | security_stop_applies | Block affected operations immediately and arrange a safe pause; retain actual running/stopping observations under Q2. |
| G01 | goal | active, blocked, suspended | finite_satisfaction | achieved | finite_goal, criteria_pass, before_work_deadline | Stop plan dispatch; withdraw unanswered requests; valid accepted tasks may finish. |
| G02 | goal | active, blocked | standing_satisfaction | active | standing_goal, criteria_pass | Report satisfaction and continue monitoring; standing goals do not become achieved. |
| G03 | goal | active | temporary_obstacle | blocked | no_progress_possible | Record blockers and bounded reassessment; keep accepted task outcomes visible. |
| G04 | goal | blocked | reassess | active | blockers_cleared, authorised, before_work_deadline | Resume only permitted pursuit; do not reset allowance counters. |
| G05 | goal | active, blocked | suspend | suspended | owner_command, revision_matches | Stop plan dispatch and withdraw unanswered requests; accepted tasks may finish. |
| G06 | goal | suspended | resume | active | owner_command, revision_matches, blockers_cleared, authorised, before_work_deadline | Explicitly resume pursuit under current constraints. |
| G07 | goal | suspended | resume_with_blocker | blocked | owner_command, revision_matches, blockers_remain | Resume owner permission to pursue; record the remaining blocker. |
| G08 | goal | active, blocked, suspended | cancel | cancelled | owner_command, revision_matches | End goal pursuit; withdraw unanswered requests and request child cancellation; track uncertain stopping separately. |
| G09 | goal | active, blocked, suspended | fail | failed | definitive_failure | End pursuit, withdraw unanswered requests, request cancellation of unfinished tasks, and preserve effects. |
| G10 | goal | active, blocked, suspended | finite_deadline | expired | finite_goal, goal_deadline_configured, deadline_reached | End pursuit; apply expiry cleanup without claiming child work stopped. |
| G11 | goal | blocked | increase_allowance_and_reassess | active | owner_command, revision_matches, allowance_increased, blockers_cleared, authorised, before_work_deadline | Keep requestsUsed unchanged; preserve all permissions and deadlines. |
| E01 | event_receipt | absent | receive | pending | authenticated, authorised, event_schema_valid, new_event_identity | Persist receipt and inbox item before acknowledgement. |
| E02 | event_receipt | pending, processed, ignored | redeliver | unchanged | authenticated, same_event_content | Return original receipt; do not create another work instance. |
| E03 | event_receipt | pending | process | processed | processing_pending | Persist goal updates, work intents and processing marker in one local transaction. |
| O01 | outgoing_intent | pending | claim_dispatch | claimed | authenticated, authorised, membership_current, dispatch_scope_permitted | Serialise claim with local goal changes; afterward an in-flight race requires withdrawal/reconciliation. |
| P01 | plan_step | waiting | dependencies_pass | ready | required_validation_passes, authorised | Permit scheduling subject to current goal, deadline and capacity checks. |
| P02 | plan_activation | candidate | activate | active | methods_approved, graph_valid, authorised, dispatch_scope_permitted | Atomically update the goal plan reference; preserve accepted work and prevent two active revisions. |
| P03 | plan_revision_attempt | eligible | begin_replanning | counted | revision_allowance_available, authorised, dispatch_scope_permitted | Record a consumed revision attempt before planning; a failed attempt does not reset usage. |

The `G01` transition applies only to finite goals, `G02` only to standing
goals, and `G10` only to finite goals with a configured deadline. An accepted
task can supply satisfaction evidence while its goal is suspended; recording
achievement does not resume dispatch. A goal cancellation ends pursuit
immediately, while task cancellation requires confirmed cessation. This is
why goal and task lifecycle values do not imply the same stopping evidence.

## Permission matrix

Every action requires authenticated identity and the applicable role/policy checks.
Protected peer exchanges also require current online membership of the affected
participants. Identifiers and body fields do not establish those permissions.

| Action | Who may act | Additional boundary |
| --- | --- | --- |
| Admit, suspend, remove a network participant | The administrator of that network | Membership control grants no access to owner inputs, plans, or results. |
| Discover capabilities | An approved participant under network policy | Discovery does not grant execution or disclosure permission. |
| Create/control a local goal or explicitly increase its allowance | Its authorised owner through management API/CLI/SDK | Use the current record revision. An increase preserves used units and cannot bypass inherited bounds or explicit deny. |
| Send a work request | An authorised requester, including a permitted delegating participant | Require a bound request unit and original-owner permission for any disclosed metadata/input. |
| Accept/decline a request | The addressed provider | Check exact contract, admission state, deadline, capacity, and current provider policy. |
| Withdraw an unanswered request | Its authenticated requester | A closure may precede original delivery. If already accepted, return the existing task decision. |
| Inspect a request/task or retrieve results | Its authorised requester, provider, or applicable owner | Scope access to that record and permitted fields. Other approved agents do not gain access merely by knowing an ID. |
| Deliver input | The authorised input sender for the accepted task | Recheck disclosure permission, task state, deadlines, receiver constraints, and actual input schema. A URL/reference is not automatic authority to fetch. |
| Request task cancellation | Its authorised requester or applicable owner; cascade through recorded delegation | Sending a request does not confirm stopping. Local controls respond to security suspension independently of whether an affected peer can send another request. |
| Record provider task observations | The task's provider | It cannot supply requester-controlled validation or directly change the requester's goal state. |
| Record result validation or goal satisfaction | The requester/goal runtime using owner-approved checks | A provider's assertion is evidence to assess, not authority to mark its own work validated by the requester. |
| Publish an event | A source authorised for the receiving event interface/type | Bind `sourceId` to the authenticated source. Agent-originated protected exchanges retain membership checks. |
| Activate plans or claim outgoing work | The trusted local runtime under current owner policy | Verify local revision, approved references, scope, deadlines, budgets, and security controls. A peer cannot assert these checks passed. |

Human owner management is distinct from peer participation. Exact OAuth scopes,
identity bindings, and stop-control behaviour during authority-service outages
are Q3 mechanisms; no schema field substitutes for them.

## Mandatory semantic checks

| Check | Required rule |
| --- | --- |
| Temporal order | `acceptBy <= inputDueBy <= completeBy` for deferred required input; otherwise `acceptBy <= completeBy`. Current decision time must be strictly before an applicable deadline. |
| Timely decisions | Acceptance is established by the provider's durable decision, not reply arrival time. Missing replies remain uncertain. Goal satisfaction is confirmed at the goal's runtime before its own deadline. |
| Accepted terms | Preserve the exact contract and a fingerprint of the original request. Do not replace required input or constraints silently. Keep payload and retained metadata separately subject to Q5 retention. |
| Allocations | Match the original goal and its agent. Bind/verify the allocation against this request, recipient, contract, lineage and limits through Q2/Q3. A shape-valid reference proves none of these by itself. |
| Input and constraints | Validate decision metadata, inline/delivered input, and application constraints against the matching approved capability schemas before the respective action. |
| Definition identity | Check canonical content digests for published contracts. Referenced methods/checks/types must resolve to the local owner-approved versions; hashes do not grant approval. |
| Duplicate request/event content | Same authenticated identity and stable ID with identical semantic content returns the existing record. Changed content under that ID is a conflict; it cannot overwrite accepted terms or the original event. |
| Plan graph | Unique step/dependency IDs, known dependencies, acyclic graph, declared dataflow dependencies, valid JSON Pointers, and no overlapping input targets. |
| Plan activation | Keep one active plan reference per goal; use local revision checks. A new plan does not replay accepted or uncertain work. |
| Result evidence | Provider completion, schema checks, and requester-controlled validation remain separate. Missing checks and validator errors do not assert semantic success or failure. |
| Cancellation | `cancelled` requires confirmed stopping/never-starting and resolved affected children. An expired record can retain unknown execution or a later completion observation. |
| Record authority | Match provider, requester, addressed recipient, and record ownership. Never accept peer-written owner policies, approvals, or requester validation through a task report. |

## Explicit handoffs after Q1

| Design group | Remaining mechanism/parameter |
| --- | --- |
| Q2 | Worker isolation and safe interruption; physical running/pending slot accounting during pauses; durable allocation/claim protocol and lost-reply reconciliation; external-effect retry safety; cancellation cascades and reconciliation. Distinguish fresh goal-plan dispatch from continuation of valid already accepted work when the original goal is achieved or suspended. |
| Q3 | Token/identity profile, authenticated record ownership, allocation verification, live membership/race windows, clock/authority trust, suspension timing and stop controls. |
| Q4 | Policy/approval formats, numeric defaults, priority changes/ageing, readiness after repeated blocking, resource/search limits, and explicit standing-goal allowance renewal. |
| Q5 | Payload/artifact transfer mechanism, provenance, evidence/error detail, retention/deletion, and deduplication/tombstone lifetime. |
| Q6 | Library/version choices, HTTP routes/statuses, database transactions and migrations, deployment/worker topology, clock-health checks, and operational recovery tooling. |
| Q7 | Implemented acceptance tests, adversarial/fault scenarios, workload limits, measurements, and release criteria. |

Schema verification covers the local examples and graph/data invariants, not the
truth of remote claims or the implementation of these mechanisms.

## Guard definitions

| Guard | Required fact |
| --- | --- |
| `authenticated` | The acting identity has been authenticated by the receiving service. |
| `authorised` | Current owner policy and role checks permit this action; ordinary approval cannot override deny. |
| `membership_current` | Required online membership checks succeeded for the affected participants. |
| `contract_exact` | The requested immutable contract is available and matches the request. |
| `admission_open` | The capability is accepting new work and is not draining for an upgrade. |
| `pending_capacity` | The pending-task limit can accommodate this acceptance atomically. |
| `unit_verified` | The original goal agent allocated this request unit and its binding is valid under Q2/Q3. |
| `before_acceptance_deadline` | The local decision time is strictly before acceptBy. |
| `deadline_reached` | The applicable input/work/finite-goal deadline has been reached. |
| `before_work_deadline` | The deciding runtime is strictly before every applicable deadline; tasks always have one, while a goal may lack its own overall deadline. |
| `finite_goal` | The goal kind is finite. |
| `standing_goal` | The goal kind is standing. |
| `goal_deadline_configured` | The finite goal has an explicit or inherited effective deadline. |
| `inputs_valid` | Required input is available and satisfies its accepted schema. |
| `approvals_valid` | Every required operation-specific approval is valid for this action now. |
| `running_capacity` | A running-task slot can be obtained within the owner limit. |
| `no_stop_request` | Cancellation and security controls do not prohibit beginning this work. |
| `reconciled_safe` | Interrupted work has a reconciled outcome permitting this continuation without unsafe replay. |
| `cessation_confirmed` | Stopping or never-starting is confirmed, including affected delegated work. |
| `not_already_completed` | Work has not already completed; already-finished execution is not rewritten as cancellation. |
| `completion_reported` | The provider durably reported completion in time; this is not result validation. |
| `definitive_failure` | A declared failure or definitive inability is established, not merely lost contact. |
| `owner_command` | An authorised owner issued the management command. |
| `revision_matches` | The owner command targets the current revision; serialisation prevents lost updates. |
| `criteria_pass` | The owner-approved satisfaction criteria pass with recorded evidence. |
| `no_progress_possible` | No new permitted plan step can proceed; a temporary reason is recorded. |
| `blockers_cleared` | The relevant temporary blockers are cleared under current permissions and limits. |
| `blockers_remain` | The owner resumed pursuit but another temporary blocker remains. |
| `allowance_increased` | The owner explicitly raised the total limit without resetting used units. |
| `event_schema_valid` | The authorised source event matches its registered type/schema and content limits. |
| `same_event_content` | The authenticated source/event ID already has identical content. |
| `new_event_identity` | The source/event ID is new within the deduplication guarantee. |
| `processing_pending` | The inbox item has not already produced its recorded work intents. |
| `dispatch_scope_permitted` | The current goal/accepted-task scope permits this intent; terminal goal results cannot create fresh goal-plan work. |
| `required_validation_passes` | The step dependency has the required completion, schema and application checks. |
| `same_request_content` | The authenticated requester/request ID has the same semantic content as the stored request. |
| `prerequisites_unmet` | A current execution prerequisite is unmet and a wait reason is recorded. |
| `security_stop_applies` | A known security suspension or revocation requires affected work to pause at safe points. |
| `methods_approved` | Every method/check reference used for the plan is currently owner-approved. |
| `graph_valid` | Step identities, dependencies, acyclicity and explicit input bindings are valid. |
| `revision_allowance_available` | The goal can record another revision attempt without resetting or exceeding its allowance. |
