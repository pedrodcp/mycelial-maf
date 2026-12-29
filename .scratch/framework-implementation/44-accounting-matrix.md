# Accounting producer matrix

Ticket [44](issues/44-recovery-accounting-capture.md) starts from
`9cc7867738512cf432450bcc23cfdf04e0627974` on `develop`.
PR #33 integrated ticket 31 at `b76db03904938f1dcf206ba53f1ff34df4da4acc`.
The [approved specification](../framework/spec.md) and
[independent evidence ADR](../../docs/adr/0002-independent-recovery-evidence.md)
define the source capture rules.

## Allocation and goal accounting

| ID | Owning transition | Dependent use and installed check |
| --- | --- | --- |
| A1 | `AllocationStore.allocate/_scope` charges an inherited request to its root goal. It pins the parent acceptance, first allocation identity, bound and numeric limits. | The allocation SDK refuses a child while parent proof is pending. Provider claim and a competing child wait for issuance proof. Exact retry preserves the charge. |
| A2 | `AllocationStore.claim` commits the first claimant's source proof and the effective inherited constraints. Later tightening uses a distinct bound transition. | Compare the same provider claim before and after publication. Check that authority, clocks and constraints still match the original safe bounds. |
| A3 | `observe_acceptance/reconcile` preserve the first authenticated acceptance or definite denial. Confirmed settlement uses the original hold. | Interrupt custody after the provider's decision. An unknown outcome keeps its reservation. Exact reconciliation publishes before slot reuse. |
| A4 | `_close_elapsed` handles an elapsed unclaimed allocation. Goal stop closes unanswered scope and keeps unresolved provider reservations. | Check that the absolute deadline denies use during custody loss. Confirm closure and reuse without refunding the spent request unit. |
| G1 | `GoalStore.submit/change/save` retain the goal identity, revision, lifecycle, deadlines, scope closure and cumulative budget. | Interrupt owner command publication. Goal read, planner entry and competing budget changes remain blocked. Exact retry exposes one change. |
| G2 | `GoalStore.advance/expire_due` and terminal goal outcomes retain mandatory denial and reservations. | Check expiry during unavailable custody and block fresh reuse of an expired slot while proof remains pending. |
| G3 | `RenewalStore.activate/process` retain the policy digest, interval identity, original clocks and cumulative usage. | Block a fresh allowance when publication stops. Repeat the same renewal and verify one top-up. |
| P1 | `PlanningStore.begin/abandon` charge one revision and retain the first attempt identity, bounds and state. | Check the installed planner's revision and attempt bounds under exact retry and competing use. |
| P2 | `PlanningStore.activate` commits active plan control and prepaid step counts. Ticket 31 retains the plan body bound. | Test the active plan and fresh step selection while the accounting terminal is pending. Preserve the original attempt deadline. |
| P3 | `prepare_step/abandon_step/check_subgoal` and observed step settlement hold or release the actual step slot. | Interrupt the owning step reservation and release through the installed planner. A pending relay cannot allow dispatch or slot reuse. |

Ticket 31 already captures root goal-plan issuance, first unchanged provider
claim, known unclaimed expiry, first accepted task observation and exact
parent-linked continuation and settlement. Ticket 44 keeps those typed records
and uses their lineage for the related inherited transitions.

## Task capacity and quota

| ID | Owning transition | Dependent use and installed check |
| --- | --- | --- |
| C1 | `WorkStore._receive` commits the request and pending reservation. It binds the authenticated principal and the original request clocks. | The peer work API with capture active refuses acknowledgement and competing admission while proof is pending. Check receipt, quota and capacity use under exact retry. |
| C2 | `WorkStore._release` and its bounded maintenance path release a confirmed hold after withdrawal, expiry or confirmed stop. | Peer task cancellation commits during custody loss. The confirmed hold stays occupied until release SQL. A pending terminal blocks competing admission. |
| C3 | `WorkScheduler.observe` updates ranking. `probe/candidates` and worker preparation consume capacity. | Keep restrictive readiness updates available. A positive scheduling choice requires current capacity and quota proof. |
| C4 | `WorkerStore.prepare/finish/return_pending` and `ExecutionRecovery.reconcile_stopped` reserve or release running and return capacity. Ticket 31 owns the exact authenticated worker launch and stop capsules. | Installed launch, stop and return checks verify acknowledgement and original hold reuse. An enrolled accounting source requires the original worker capture profile for these paths. |
| Q1 | Runtime `store.charge` binds the quota intent to the original operation and its available request digest. The signed balance excludes DPoP replay bytes and staged cleanup charges. Both count toward the live cap. An ordinary change is checked at its first charge and reserved last, immediately before the SQL commit. A mandatory change, or a charge in a savepoint, is reserved at once. | Interrupt original collection and TLS enrollment after durable intent. Retry through new SQL and, for TLS, fresh DPoP. Check one exact intent and terminal per owner. Check the held content, policy, membership, watch and planning boundaries in the validation record. |
| Q2 | Runtime `store.charge_publisher` retains numeric quota for the authenticated principal and the original operation. | Enroll two principals through the installed TLS API. Check the denied contender leaves no membership or charge. Publish and retry the same eligible enrollment. |
| Q3 | Mandatory cleanup commits local removal and exact staged metadata occupancy. A separate quota transaction publishes the staged storage charge and any exact storage or publisher refund. | Expire a record while custody is down. Check deletion succeeds and quota remains held. Check the earlier signed business intent still retries. Interrupt the cleanup terminal and verify dependent use waits until publication. |

Existing task acceptance transfers an existing hold to the accepted task.
It keeps its child and action proof. Ticket 44 owns numeric reservation
accounting and dependent reuse. Tickets 45–48 own their action, child, session
and delivery outcomes.

## Fault coverage

Each cell names the installed test. "Before SQL" ends the source after the signed intent.
"Before publication" ends it after the SQL commit. "Outage" stops the custodian. "Retry" is
the exact request again, from a new process or a restarted service. "Contender" is another use
of the same slot or two retries at the same time. "Loss" destroys the source database and reads
the independent records.

| Row | Before SQL | Before publication | Outage | Retry and contender | Loss |
| --- | --- | --- | --- | --- | --- |
| A1 | inherited, first plan | inherited, receipts | inherited | inherited, committed issue | inherited |
| A2 | allocation faults | allocation faults, narrowed claim | allocation faults, narrowed claim | allocation faults | allocation faults |
| A3 | first observation | first observation, receipts | withdrawal, stopped task | withdrawal, stopped task | allocation faults |
| A4 | allocation faults | allocation faults, receipts | allocation faults | allocation faults | allocation faults |
| G1 | goal commands | goal commands, goal budget | goal commands, goal stop | goal commands | goal commands |
| G2 | derived changes | derived changes | goal stop, full relay | derived changes | derived changes |
| G3 | standing renewal | standing renewal | standing renewal | standing renewal | standing renewal |
| P1 | condition retry, plan attempts | condition retry, plan attempts | plan attempts | plan attempts | plan attempts |
| P2 | condition retry | condition retry, step hold | not repeated | condition retry, step hold | plan attempts |
| P3 | plan attempts, subgoal checks | plan attempts, subgoal checks | plan attempts, subgoal checks | plan attempts, step hold | plan attempts, subgoal checks |
| C1 | admission | admission | admission | admission | admission |
| C2 | cancellation, release restarts | cancellation, release restarts | release restarts | release restarts | admission |
| C4 | worker stop and return | worker stop and return | worker stop and return | worker stop and return | tickets 31 and 47 |

- "Allocation faults" is `test_recovery_allocation_faults_postgres.py`.
- Goal commands, goal stop, plan attempts, standing renewal, derived changes and subgoal checks
  are in `test_recovery_accounting_faults_postgres.py`.
- Admission, cancellation and release restarts are in
  `test_recovery_capacity_accounting_postgres.py`.
- The others are the older `test_recovery_*` files that the [validation record](44-validation.md)
  lists.

C3 changes no accounting state. Q1 to Q3 have their own cases. "Not repeated" means that another
row checks the same code for that fault. The exhausted request budget (`goal_request_exhausted`)
has a normal and a signed record check, but no interruption test. It uses the same mandatory
path as an expired goal.

Three limits are intended and visible in these tests:

- An owner stop or an expired deadline during an outage keeps the denial. The missing proof
  stays an explicit gap, and the goal stays closed.
- A subgoal check that loses its outcome before SQL stays spent. A retry reports `checking` and
  starts no second worker.
- A revision block that waits for publication is completed by the service's relay publisher. An
  owner call only sees it as pending.

## Exit criteria and evidence

| Criterion | Boundary and check |
| --- | --- |
| 1. Finite matrix | The tables identify the accounting owners and distinguish existing ticket 31 producers. |
| 2. Ordering | The installed tests interrupt before SQL and before terminal publication. Mandatory denials preserve the original deadline or hold. |
| 3. Behavior and recovery | Use authenticated APIs and installed compatibility SDK calls. Check exact retries, concurrent contenders, restart and independent evidence after source loss. |
| 4. Data and privilege | The custody protocol accepts closed control facts. Check the pinned authority/profile, runtime relay grants, signed terminal and frame/storage bounds. |
| 5. Verification | The [validation record](44-validation.md) records commands, configuration, results and review findings. |
| 6. Quarantine | Independent evidence retains empty coverage. Ticket 49 owns reconciliation. Ticket 50 owns authority to enable restored work. |
