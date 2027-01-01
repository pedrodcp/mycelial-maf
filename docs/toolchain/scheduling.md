# Capacity and ready work scheduling

Ticket [16](../../.scratch/framework-implementation/issues/16-capacity-and-readiness-scheduling.md)
adds durable owner scheduling to the trusted-process and restricted Linux worker
interfaces. A priority is ordering information; it never grants execution or
extends an accepted deadline.

## Owner controls and inspection

Use the existing definition registration/activation API to change a validated
`LimitsProfile`. `priorityDefault` supplies the base priority for newly accepted
tasks; `priorityCeiling` and `priorityAgeSeconds` pin their bounded ageing rules;
`runningTaskLimit` and `pendingTaskLimit` are desired capacity. Requesters
cannot set priority. Accepted tasks retain their base priority/ageing rules, contract and
original deadlines when defaults change. The current physical executor has two
capability slots; a larger desired limit alone does not provision more executors.

Owner-only reads, on the control listener with fresh `owner:records:read` DPoP:

- `GET /v1/owner/agents/{agentId}/capacity` returns `CapacitySnapshot`.
- `GET /v1/owner/agents/{agentId}/tasks/{taskId}/scheduling` returns `SchedulingSnapshot`.

`WorkerClient.capacity()` and `.scheduling(task_id)` use these routes. CLI:

```sh
mycelial task capacity --profile owner.json --url https://agent-control.example/ --agent-id UUID --json
mycelial task scheduling --profile owner.json --url https://agent-control.example/ --agent-id UUID --task-id UUID --json
```

Inspection reports the last persisted observation, not an execution permit or
an assertion of current online membership. The runtime rechecks all prerequisites
at dispatch. Reads cannot earn waiting credit or choose a task's priority.

## Ordering and readiness

The scheduler rotates batches of four pending tasks, checking current handler
activation, policy/consumed approval, retained valid input, contract, peer
membership, disk admission and original deadlines. Blocking one batch cannot
permanently hide later tasks. Ready candidates use descending effective priority,
then their current `readyAt`, then stable task UUID. Each selected task undergoes
independent current checks before the durable launch transaction.

Effective priority is
`min(priorityCeiling, basePriority + floor(eligibleReadySeconds / priorityAgeSeconds))`;
the reference defaults are ceiling 3 and interval 60 seconds.
Fractional observed waiting time is retained. A runtime keeps a monotonic observed-uptime counter across successful scheduler
ticks at most five seconds apart. Ready observations under the same runtime and
coordinator generation earn only the difference in that counter, even if a full
queue takes several bounded scans to revisit. Failed ticks, longer gaps and
downtime add no uptime. A not-ready observation earns no interval credit. Restart
preserves earned credit and FIFO time; a genuine not-ready observation clears
current FIFO time while preserving credit. A recovered task establishes a new
FIFO interval when it becomes ready again.

The readiness poll runs one time per second. An accepted task, a received task input
and a job that ends also start it at once. This early start is only a hint: each poll
reads the database and repeats all checks, and two polls never run together.
The readiness poll does not wait for execution. A bounded capability executor
runs jobs independently of ordinary and reserved control ingress executors.
No capability job holds a database connection while waiting on its process or
launcher. Existing separate control connections, listeners, ingress reservations
and launcher stop/control admission remain in force. Decision execution is still
disabled pending ticket 20; it cannot borrow these resources.

## Capacity and stopping

Admission, start, return and completion serialize on durable local locks:

```text
admit:  require P + R < pendingLimit; P += 1
start:  require N < runningLimit and P + R <= pendingLimit
        P -= 1; R += 1; N += 1
return: trusted local stopped evidence; P += 1; R -= 1; N -= 1
finish: trusted local stopped evidence; R -= 1; N -= 1
lost:   retain R and N; expose uncertainRunning
```

`R = N` and nonnegative counters are database constraints. A capacity revision
advances on every counter update. Reductions can leave committed usage above a
new desired ceiling: the runtime retains that usage and drains without preemption.
A reserved return place can be consumed even during that drain. Expiry and lost
contact do not fabricate stopping or release unknown remote outstanding work.

`WorkerStore.return_pending` is an installed supervisor compatibility boundary,
not an HTTP action or worker-supplied claim. It requires the current bound session
and trusted stopped process observation. It restores pending accounting and keeps
the task recovering behind its existing job fence. It does not validate a
checkpoint, resume code, replay work, or settle shared remote reservations.
Checkpoint continuation and distributed reconciliation remain ticket 18.

## Migration and qualification boundary

Stop services, retain a control backup, run the explicit operator migration to
`0012_scheduling`, refresh the explicit runtime DML grants with
`mycelial.services.operator.grant_runtime` in the operator transaction, then deploy
matching builds. The migration preserves existing
accepted terms/jobs/counters and adds observed scheduling state plus capacity
revisions. Existing pending tasks acquire the active owner's base default on
first observation. Downgrade is refused; application rollback requires a build
compatible with the forward schema. Do not delete jobs or reservations to retry.

The ticket's evidence is recorded in the local tracker and PR body. Component
checks do not qualify the full rootless deployment, large workload, distributed
continuation, decision execution, or private-preview release gates.
[Cancellation and expiry](cancellation.md) add stop intent and stopping evidence
without releasing unknown running/return reservations.
