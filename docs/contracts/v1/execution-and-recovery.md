# Execution and recovery design

Decision: Q2 approved on 2026-11-05.
Scope: Design records and transitions; no worker, broker, or distributed runtime
is implemented by these documents.

This formalises the approved
[execution-and-recovery design](../../../.scratch/framework/execution-and-recovery-proposal.md)
and extends the [Q1 contracts](README.md). All record entry points are in the
self-contained [schema bundle](protocol.schema.json).

## Record ownership and meanings

| Record | Writer and meaning |
| --- | --- |
| `ExecutionContext` | The runtime binds a job to a task, goal, or request. Body fields do not authorise access to that context. |
| `WorkerJob` | The local runtime selects an approved immutable handler and launch profile. A job ID identifies one supervised worker instance; an attempt can continue through successive jobs only from a valid checkpoint. |
| `SupervisorStopEvidence` | The trusted local supervisor reports stopping, yielding, or never-starting. Never-started evidence also closes delayed launch for that job ID. |
| `ActionIntent` | The runtime broker records a bound protected action before dispatch. The record refers to parameters rather than exposing credentials or arbitrary environment variables. |
| `ActionReceipt` | A trusted adapter records the response and separately records whether its external effect is known. An error response can leave an effect unknown. |
| `CheckpointRecord` | The runtime validates worker-produced state against the approved handler/checkpoint schema and local action ledger before recording it as usable. A checkpoint is data, not an instruction to execute received code. |
| `AllocationBinding` | A goal-plan requester or permitted accepted-task participant commits minimal lineage, recipient, exact contract, deadlines and a request-intent digest. It does not transfer input to the allowance authority. |
| `AllocationRequest` | The authenticated requesting agent asks the original goal agent for that binding. A fresh goal-plan requester must be the goal agent; delegated continuation must name a parent task belonging to the requester. |
| `AllocationRecord` | The goal agent alone writes the durable charged unit, claim state, and independent provider acceptance observation. A claim is not evidence that a task exists or ran. |
| `AllocationClaim` | The addressed provider verifies/claims the exact issued binding online. Its authenticated identity must match the recipient. |
| `AcceptanceObservation` | The authority stores the addressed provider's authenticated admission observation separately from the allocation claim; unknown remains a valid outcome. |
| `CapacitySnapshot` | The local runtime records pending use, return reservations, running use and its uncertain subset. Worker claims cannot free slots. |
| `RemoteConcurrencyReservation` | The goal authority records potentially active outgoing work. Uncertain or merely timed-out work remains held. |
| `RecoveryDecision` | An authorised runtime records safe checkpoint continuation, a separately authorised new request, waiting for evidence, or settlement. It cannot mutate another provider's execution record. |

Authenticators, service roles, trusted supervisor binding, and job-session proof
formats are Q3 work. A record with a valid shape is not authenticated evidence.
Physical launcher topology and container settings are Q6 work.

## Worker and action boundary

The runtime never accepts peer-selected commands, images, mounts, environment
variables, or privileges. The owner-controlled launcher maps an approved profile
reference to fixed local configuration. It supplies only that job's staged input,
bounded temporary/output storage, and a constrained communication channel.
Arbitrary host paths, agent/database credentials and container-control access are
excluded. The agent runtime does not receive a container-daemon socket.
Do not import owner extension modules into the API/control process merely to
inspect them. Obtain metadata through approved manifests or bounded workers.

Use fresh restricted Linux worker containers for execution attempts and developer
extensions. Untrusted application-schema validation and expensive planning/parsing
also run with bounded worker resources. Built-in envelope checks remain bounded
at ingress. Decision-only jobs cannot request protected work actions; capability
jobs can only request actions through the runtime-controlled interface.

The broker derives the job, generation, allowed adapter and purpose from its
trusted registry/session. It rechecks current policy, applicable membership,
operation-specific approvals, deadline and destination before each protected
operation. It never trusts a worker's assertion that these checks passed. Failure
or timeout of an optional policy extension denies the proposed operation.

Persist a monotonically changing local generation when worker control changes.
Old job sessions cannot issue new actions after closure or replacement. A stable
job identity makes repeated launcher lookup/start/stop commands idempotent; a
missing launcher reply does not justify starting another worker under a new ID.
The supervisor enforces the job deadline even if the agent runtime disappears.
Terminal job IDs remain closed to delayed launch commands; a valid checkpoint
continuation creates a new supervised job, not a reopened old worker instance.

## External actions and recovery

Use a stable local action identity for an approved operation/action key and
parameter fingerprint. Reusing that identity with different parameters is a
conflict. Store the intent and dispatch marker before the external call leaves.
Store response/effect evidence afterward. There is no transaction across the
local database and an external system.

Use an external idempotency facility only within its actual destination/principal
scope. A retry at another provider does not inherit a global exactly-once
guarantee. An ambiguous call is reconciled through an authorised adapter before
unsafe repetition. Adapter-level retransmission remains the same bound action;
it cannot disguise another business action or bypass operation limits.

Checkpoint continuation requires the same task/operation and compatible approved
handler version, validated state and action receipts, confirmed stopping/yielding
of the previous local job, and current permissions/time limits. It continues
non-repeated work. Without a usable checkpoint, request a new execution attempt
through ordinary work-request admission, with a new request ID/unit and no later
completion deadline. The original intended operation may remain correlated.

A requester can make that new request under its own authority. A provider can
seek permitted delegated work under the accepted parent-task rules. Neither can
impersonate the other or silently restart an old capability function. Safe-to-repeat
work may permit another attempt despite an unresolved earlier effect only when
owner-approved safety checks and all capacity/deadline/permission checks permit
it. Uncertain earlier work remains recorded; its reservation is not erased.

## Allocation transaction and fingerprint

Fingerprint the canonical object containing `protocolVersion`, `networkId`,
`requesterAgentId`, `recipientAgentId`, and the work-request payload without
`requestUnitRef`. Exclude transport `messageId`/`sentAt` and credentials. This
commits the intended request without a circular reference to its future unit.
The final accepted `WorkTerms.requestSha256` pins the complete request afterward.

The allowance authority receives binding metadata and the fingerprint, not raw
input or decision metadata. The provider recomputes the fingerprint from the
actual addressed request. Disclosure permission remains a separate check.

Allocate under a unique `(goal, authenticated requester, requestId)` key. In one
local transaction check scope/lineage/deadlines and available request/outstanding
capacity, charge one unit, and create the allocation plus shared reservation.
Return only after durability. Repeated identical requests return the allocation;
changed bindings conflict. A lost response cannot charge a second unit.

Before accepting, the provider verifies/claims the unit online. Match its
authenticated identity, exact binding and current goal/parent scope. The claim
must precede `acceptBy`; `expiresAt` is that same boundary. Record the claim
durably before acknowledging. Provider acceptance remains its own atomic local
transaction; report/observe its outcome independently. There is no distributed
atomic commit between authority and provider.

Claim closure serialises with claiming. Once closed, it cannot authorise a fresh
acceptance. If a unit expired without ever being claimed, close it and release
its never-active concurrency reservation. If claimed, do not infer acceptance or
non-execution: reconcile the provider's durable decision/task. In both cases the
issued request unit stays charged. No decline or uncertain delivery automatically
refunds it; the goal owner may explicitly raise the total allowance.

The existing `requestsUsed` counter therefore counts issued request units,
including units whose subsequent delivery fails. It is not merely a count of
successful deliveries.

Fresh goal-plan allocations stop on suspension or terminal outcome. Valid tasks
already accepted may receive narrowly scoped continuation allocations after goal
achievement/suspension if needed for their original contract. Verify recorded
parentage and remaining inherited constraints. This does not reopen a root plan.
Failure, cancellation, expiry, or applicable security withdrawal blocks affected
continuation and starts stopping/reconciliation.

## Capacity accounting

For a local agent let `P` be pending use, `R` reserved pending return places,
`N` held running slots, and `U` the uncertain subset of running slots:

```text
0 <= P, R, N, U
P + R <= pendingLimit
N <= runningLimit
R = N
U <= N
```

| Event | Atomic accounting |
| --- | --- |
| Admit new pending task | Require `P + R < pendingLimit`, then increase `P`. |
| Begin local execution/launch | Require a running slot; decrease `P`, increase `R` and `N`. |
| Confirm safe yield while task remains open | Increase `P`, decrease `R` and `N`; the reserved place guarantees room. |
| Local worker becomes unreachable | Keep `R` and `N`; mark it in `U` until reconciled. |
| Confirm worker stopped for terminal work | Release that task's `R` and `N`, and its uncertain marker if present. |
| Expire/cancel a pending task with no worker | Release `P`; preserve any separate remote/child uncertainty. |

All changes use durable local record/revision checks. A callback/validation worker
uses its separately bounded executor resources; it does not masquerade as a new
capability task. Q4 specifies numeric sizes, fairness and worker-pool defaults.

Shared goal concurrency reserves potentially active outgoing tasks before dispatch,
including undecided requests. Release only on authoritative never-accepted
closure or settled execution evidence. Deadline expiry alone releases neither
unknown remote execution nor its reservation. A provider's safe local pause does
not silently release and later reacquire a global reservation; it remains held
until that outstanding task is settled. Each delegated task has its own record.

## Cancellation and failure traces

On cancellation, expiry or security withdrawal, the broker first blocks fresh
affected work actions and delegation. Only explicitly permitted bounded stopping,
cleanup or reconciliation continues. Cooperative stopping is followed by local
supervisor termination after the configured grace period when necessary. Never
use ordinary cleanup to obtain fresh work authority or extend the work deadline.

| Failure or race | Required result |
| --- | --- |
| Runtime dies after a launch command, before its reply | Reconcile the original job ID with the supervisor; no second blind launch. |
| Worker reports "stopped" but supervisor cannot confirm | Keep local capacity reserved and execution uncertain. |
| Worker dies after an external effect but before a receipt | Preserve an uncertain action; query the authoritative outcome or require a supported safe-repeat decision. |
| Allocation commits but its response is lost | Retry lookup using the same request identity; return the same charged unit. |
| Provider claim commits but it crashes before acceptance | Claim remains charged; query provider admission records before asserting a task existed or never started. |
| Provider acceptance commits but the reply is lost | Repeated original request lookup returns its original task reference. |
| Unit was never claimed before expiry | Close claiming durably, release never-active concurrency, retain its consumed request unit. |
| Task deadline passes with delegated work unreachable | Stop fresh work; request cancellation; retain uncertain descendant records/reservations. |
| Goal achieves while an accepted task still needs permitted delegation | Allow only continuation of its original contract within existing authority/deadlines/budget. Never dispatch a new root-plan branch. |
| A running task needs approval while the visible queue is full | Its reserved return place permits a safe yield; no queue overflow or false slot release. |
| A stale job tries another broker action | Reject its generation/session before any external operation. |

Completed effects are not rolled back automatically. Local stopping is not proof
that an external system or another owner's worker stopped.

## Verification and remaining boundaries

[Execution examples](execution-examples.json) cover record shapes, allocation
binding/fingerprints, timing, conservative counters and recovery invariants.
[Execution transitions](execution-transitions.json) record the named guards and
failure examples. Run both checkers described in [README.md](README.md).

These checks do not verify a container boundary, supervisor authenticity,
database concurrency, external-system behaviour, or distributed recovery. Q3
provides identity/proofs; Q4 numeric/policy defaults; Q5 retention and artifacts;
Q6 host/launcher/storage implementation; Q7 actual failure/security/workload tests.

## Structured transition table

| ID | Record | From | Event | To | Required guards | Effects |
| --- | --- | --- | --- | --- | --- | --- |
| W01 | worker | prepared | launch | starting | owner_profile_approved, capacity_reserved, authority_current | Persist launch intent; use stable job identity at the owner-controlled launcher. |
| W02 | worker | starting | supervisor_running | running | job_current | Record actual worker identity without exposing agent credentials. |
| W03 | worker | starting, running | contact_lost | lost | Trusted local observation; no fresh authority | Retain running/return reservations; reconcile by job identity, never blindly launch another worker. |
| W04 | worker | running, lost, starting | request_stop | stop_requested | job_current | Block fresh work actions; request cooperative stop and bounded supervisor termination. |
| W05 | worker | stop_requested, lost, starting, running | stop_evidence | stopped | supervisor_confirms_stop | Release only local physical capacity; retain external/delegated uncertainty. |
| W06 | worker | running | safe_yield | yielded | supervisor_confirms_stop, checkpoint_valid | Atomically return task to its reserved pending place and release the local running slot. |
| A01 | action | recorded | dispatch | dispatched | job_current, authority_current, role_allows_action, intent_durable | Perform only the bound approved action with credentials outside worker context. |
| A02 | action | dispatched | reply_lost | uncertain | Trusted local observation; no fresh authority | Preserve possible external effect and deny unsafe automatic replay. |
| A03 | action | uncertain | repeat_same_action | dispatched | job_current, authority_current, safe_repeat | Keep action identity/parameter binding; new business work is not a transport retry. |
| B01 | allocation | absent | allocate | issued | request_unit_available, binding_authorised, scope_current | Charge one unit and reserve shared outstanding-work capacity in one local transaction. |
| B02 | allocation | issued, claimed | repeat_lookup | unchanged | same_binding | Return the same allocation without charging again; current authority is checked separately. |
| B03 | allocation | issued | claim | claimed | same_binding, provider_matches, claim_open, scope_current | Persist claim before acknowledgement; this is not provider task acceptance. |
| B04 | allocation | claimed | record_acceptance | claimed | acceptance_evidence | Link the accepted provider task independently of the already charged unit. |
| B05 | allocation | issued | close_unclaimed | issued | closure_required | Administrative closure serialises with claiming; used unit remains charged. |
| C01 | local_capacity | held | release | released | local_stop_verified | Release local running/return reservations together; pending re-entry consumes its reserved place. |
| C02 | remote_concurrency | held | release | released | remote_settled | Keep the work-request unit spent; do not infer external rollback. |
| X01 | recovery | recovering | continue_checkpoint | waiting | supervisor_confirms_stop, checkpoint_valid, authority_current | Continue only non-repeated work under the existing task deadline. |
| X02 | recovery | recovering | request_new_attempt | new_request | new_attempt_authorised | Use a new request ID/unit; preserve the operation lineage and original deadline. |

## Guard definitions

| Guard | Required fact |
| --- | --- |
| `owner_profile_approved` | Handler, immutable image/profile and task inputs are locally owner-approved; the peer selects no launcher settings. |
| `capacity_reserved` | A running slot and pending return place are durably reserved before launch. |
| `job_current` | The local job identity and generation match the current supervisor/runtime record. |
| `authority_current` | Current membership where required, policy, operation-specific approvals and deadlines permit the action. |
| `role_allows_action` | Only a capability job can request protected work actions; decision-only extensions have no action interface. |
| `intent_durable` | The exact action/parameters intent is durable before the external request can leave. |
| `safe_repeat` | The local ledger and owner-approved adapter checks permit repetition under a stable action identity. |
| `supervisor_confirms_stop` | Trusted local supervisor evidence confirms stopped/yielded/never-started and closes delayed launches. |
| `checkpoint_valid` | The checkpoint matches this task, handler version and local action ledger, without repeating completed work. |
| `request_unit_available` | The original goal agent can atomically charge one new unit and reserve outstanding-work capacity. |
| `binding_authorised` | The authenticated requester is permitted for this exact goal/accepted-parent lineage and immutable request intent. |
| `same_binding` | Existing allocation/claim identity has identical binding; changed parameters cannot reuse it. |
| `provider_matches` | The authenticated claiming provider matches the allocation recipient. |
| `claim_open` | The grant is not closed and its acceptance boundary has not been reached. |
| `scope_current` | Fresh goal-plan work is permitted only during pursuit; accepted-task continuation remains valid only under its original constraints. |
| `acceptance_evidence` | The provider supplies an authorised durable acceptance/decline observation; a claim alone is insufficient. |
| `local_stop_verified` | The local execution slot can be released from trusted supervisor evidence, not elapsed time or lost contact. |
| `remote_settled` | Evidence confirms the request was never accepted or that this remote execution completed/stopped; deadline alone is insufficient. |
| `new_attempt_authorised` | The acting requester has current retry authority, a new request/unit, original deadline and safe repetition basis. |
| `closure_required` | The trusted goal authority is closing unclaimed admission because of expiry, withdrawal or a relevant goal/security stop. |
