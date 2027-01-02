# Structured planning profile v1

Ticket 21 implements the existing `GoalTypeDefinition`, `PlanningMethod`,
`PlanRevision`, `PlanStep` and RFC 6901 binding contracts. This profile adds owner
inspection at `GET /v1/owner/agents/{agentId}/goals/{goalId}/plan` (`GoalClient.plan`,
`mycelial goal plan`). Reading a proposal does not authorise dispatch.

## Installed planning boundary

`PlanningStore` is the explicitly scoped installed compatibility harness. Owners
register and activate exact goal types, methods and checks through the existing
policy API/SDK/CLI. Remote bodies cannot install code, submit arbitrary executable
plans, inject observations or requester validation, or launch the planner. An
installed application calls `plan(owner_identity, goal_id)`. `enabled=False` opts
out; an installed `strategy` can select/reorder approved root alternatives. It
cannot introduce unapproved steps or persistent methods. Default selection uses
ascending preference, name, version and digest.

At most 64 activated methods are admitted to the catalogue. The current and
inherited profile tightens the hard 64 expanded-node / 8 method-depth bounds.
Expansion rejects duplicate steps/dependencies, cycles, undeclared dataflow,
malformed pointers, overlapping targets and ambiguous retained task/goal pins in
new templates. Method and goal-type identities remain immutable. Exact security
revocation prevents further use; existing active plans may retain superseded pins.
New plans use current method activations.

A subgoal remains an explicit dependency barrier. Nested steps receive escaped,
qualified IDs; local step-output references are qualified while `goal_input`
bindings retain their enclosing subgoal scope. Children inherit the subgoal's
incoming dependencies. The barrier depends on its terminal children and requires
all its declared goal checks to match before downstream application dependencies
can proceed. Binding targets construct JSON objects; bind arrays as complete JSON
values. Source pointers support object keys and array indices without coercion or
missing-value substitution. Root and enclosing subgoal input schemas are checked
before capability dispatch.

Conditions execute through ticket 20's `DecisionStore` with the installed catalogue
and optional authenticated restricted launcher. The installed `condition_input`
adapter supplies only permitted, minimised observations. Missing adapters provide
an empty context; missing facts/errors do not match. The input digest is pinned to
the plan and rechecked at activation and use; changed evidence blocks use pending
reassessment. A condition result never supplies execution permission.

## Durable attempts and dispatch

Every attempted root alternative consumes one revision unit before planning,
including the initial attempt. Failed/interrupted attempts stay charged. A bounded
attempt has the selected planner deadline, clamped to the goal deadline. No method
is invented when the catalogue, observations or handlers are unavailable. The goal
records a safe blocker. Missing methods do not consume an execution attempt.
Concurrent callers coordinate through one planning reservation and one active plan
per goal under the common owner-authority/storage lock. Repeated calls return the
same active plan; ticket 22 owns revision of active plans and automatic reassessment.

`begin`, `activate` and `abandon` expose the installed fault/restart seam. Expired
interrupted attempts can be abandoned without a refund. A new runtime cannot
activate an old holder's attempt. Activation reconstructs the approved method graph
and atomically updates `GoalRecord.currentPlanRef`. It never changes root goal
satisfaction to satisfied or interprets plan-task completion as achievement.

`prepare_step` verifies a separately registered original/derived artifact containing
exactly the materialised inline input in the existing work envelope. The artifact's
provenance, consent and disclosure controls remain mandatory. It records stable
operation identity and deadlines before dispatch. Independent steps and separate
goals share the owner's selected running-step bound, while each goal retains its
own outstanding bound. Unknown work keeps its reservation, including earlier
accepted/uncertain attempts when a replacement request becomes unfulfilled. Proven
nonacceptance and never-sent stopped/elapsed work release concurrency only. A goal
that is achieved, failed, cancelled or expired also releases a step without local
evidence when the original allocation of each request is released; a suspended goal
keeps its steps.
`abandon_step` closes never-sent work, and such a step of an ended goal, under the same
dispatch lock; closed sessions
cannot launch later or refund a request unit.

`dispatch(session, requester)` requires the same store and `context_authority=planner.scope`
on a configured `WorkRequester`. Its dispatch guard fences the active plan,
methods/checks, current goal, inputs and dependency validation. Observation-only
reconciliation keeps stable lineage available after suspension, expiry, cancellation
or method revocation; it cannot send new work. Planning mutations additionally
require the owner's `owner:goal:manage` role. Exact contracts
come only from current eligible discovery. A template contract pin is an additional
exact filter. Existing membership, schema, policy, single-use approval, original
owner disclosure, shared allocation, deadlines, candidate/retry and provider
admission checks still govern delivery. A repeated session reuses the same request;
it does not charge again or manufacture a task.

The `StepEvidence` callback is an installed requester-evidence seam, bound to the
actual accepted task in the durable work search. It must establish output retention
and permission, provider execution, and requester schema/application validation
independently. JSON cannot set this callback or its trust. Unverified/failed checks
do not satisfy application dependencies. Confirmed settling releases only concurrency,
never cumulative requests. `check_subgoal` uses approved isolated goal checks once
per barrier, retains each check's UUIDv4 invocation, pins the evidence digest,
and leaves errors/interruption unverified.
Root achievement/failure and validator trust selection remain tickets 23/27.

## Storage and scope

Apply migration `0016_planning` and refresh explicit runtime grants before using
this build. `control.plan_runs` retains attempts, immutable refs, observation digests
and safe state; `control.plan_steps` retains stable operation/input references and
deadlines; `control.plan_checks` retains spent subgoal evaluations. Plan content,
including constant bindings, resides in `payload.plan_bodies` with storage charging.
Rollback must preserve spent identities and uncertain work; downgrade is unsupported.

This is component compatibility. Automatic event/periodic driving, active-plan
reassessment, root outcomes, standing renewal, production requester validation,
full topology/workload/soak, Linux x86-64 and release qualification retain their
owning tickets. Trusted same-user Python decision workers do not establish host
isolation. No GitHub Actions are required or dispatched for these checks.

## Local qualification configuration

The reference two-second planning window remains unchanged and fails closed when
the complete check sequence exceeds it on the small ARM64 VM. The composite
condition/subgoal tests explicitly owner-activate `plannerSeconds=10` before
creating their goals; their independent condition/goal-check execution limit stays
one second. The work/disclosure fixture also selects a 90-second acceptance window
before new goals, as earlier composite compatibility cases do. These selected
profiles are component-test configuration, not reference-hardware performance
qualification or evidence that the two-second default meets the workload targets.

Current event/revision and root-outcome integrations are described in
[event reassessment](event-reassessment.md) and [root outcomes/controls](goal-outcomes.md).
Their component evidence does not supersede the remaining qualification gates above.
