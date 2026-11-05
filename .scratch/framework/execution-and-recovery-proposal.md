# Q2 design: execution and recovery

Decision: Approved by the user on 2026-11-05.
Completion: Q2 design records, transitions and examples verified; runtime implementation remains pending.
Updated: 2026-11-05

Q1 is approved and [formalised](../../docs/contracts/v1/README.md). This design
covers the user's approved E1–E6 choices for Q2 of the
[product specification](spec.md). The
[execution records and failure traces](../../docs/contracts/v1/execution-and-recovery.md)
formalise the decision. The completed Q4/Q6 designs specify numeric defaults and physical packaging.

## Decision package

| Choice | Agreed design | Cost or consequence |
| --- | --- | --- |
| E1: Worker separation | Keep capability execution and developer extensions outside the main agent runtime. For the Linux security profile, use a fresh restricted worker container for each execution attempt. Keep the local Python-process profile for trusted development. | Additional worker-launching infrastructure and startup cost; a plain child process is not presented as a host security boundary. |
| E2: Access during execution | Give workers only their task inputs and a constrained way to request authorised external actions. Keep agent identity credentials, database credentials, other tasks' data, and container-control access outside workers. | Capability integrations must use the provided action interface for protected operations. |
| E3: Cancellation and expiry | Immediately block fresh affected actions, request a cooperative stop, and terminate local workers after a bounded grace period if necessary. | Stopping a worker does not roll back an external effect or prove another owner's delegated worker stopped. |
| E4: Restart recovery | Reconcile recorded external actions first. Continue only from a valid durable checkpoint when safe; otherwise a repeated execution requires a new request/allowance unit under the original deadline. | Recovery can remain blocked until outcome evidence or owner guidance is available. |
| E5: Request allocation | Allocate units durably at the original goal's agent, bind each allocation to its exact request, and verify it online before acceptance. Charge issued units conservatively; do not automatically refund failed/uncertain delivery. | More coordination requests; explicit owner increases recover a conservative allowance shortfall without resetting usage. |
| E6: Capacity during pauses | Reserve pending return capacity for running work. Keep running capacity occupied until local execution has actually stopped or safely yielded; retain unresolved remote concurrency separately. | Admission can decline work earlier than the visible waiting count alone suggests. |

## Worker boundary

Normal peer collaboration transfers requests and data. It never installs or runs
code supplied by another participant. Owner-approved capability implementations,
planning conditions, validators, and optional policy extensions are installed by
the local owner under controlled versions.

For the Linux reference security profile, execution attempts use separate worker
containers. Workers have non-root identities, a read-only base filesystem, bounded
temporary storage, restricted system calls, and CPU/memory/process limits. They
receive only explicitly staged task input and produce bounded output. Workers
cannot access runtime storage, host mounts, container sockets, infrastructure
metadata, another task's files, or the agent's long-lived credentials.

Use an owner-controlled launcher with a narrow interface and fixed approved
images/profiles. Do not mount a container daemon socket into the agent runtime or
its workers. A peer cannot choose images, host paths, commands, mounts, or network
privileges. Physical deployment of the launcher is a Q6 design decision. Prefer
rootless operation where the supported host can enforce the required restrictions.

The one-agent-per-runtime/container rule stays in place. This proposal adds
task-worker containers; it does not put multiple agents into one runtime. Workers
can be created only for active work, subject to local capacity limits.

The local-process profile remains useful for owner-trusted development and
functional examples. A plain local Python process is not the reference boundary
for protecting a host from compromised handlers. Independently owned deployments
should use the restricted Linux profile unless an equivalent host sandbox is
explicitly designed and validated.

## Protected external actions

Workers request protected actions through a runtime-controlled interface. The
interface checks the task and operation identity, current membership where needed,
policy, operation-specific approval, permitted recipient/destination, deadline,
and limits. The worker cannot assert that these checks have passed.

Direct worker outbound access is denied by default. External-service and model
integrations use approved adapters with scoped credentials kept outside worker
context. Validate resolved destinations and redirects at connection time. Private
endpoints require explicit owner permission; legitimate local deployments remain
supported. Returned content remains untrusted data.

Custom policy checks receive bounded decision context, not unrestricted secrets
or a general action interface. A crash, timeout, or invalid decision cannot allow
the proposed operation. Worker return data cannot directly write task lifecycle,
owner policy, requester validation, or goal satisfaction.

## Cancellation and execution evidence

On cancellation, expiry, or relevant security suspension, reject fresh affected
capability actions and delegation. Permit only bounded stop/cleanup/reconciliation
operations under the appropriate authority. Ask the worker to stop cooperatively;
after a configured grace period, the launcher terminates it if required.

Confirm local stopping from the execution supervisor. Delegate cancellation
through the recorded task tree and preserve each participant's response. Unknown
child or external outcomes remain unknown; local process termination is not
evidence of global cessation. Do not perform automatic compensating changes or
assume rollback. Those would require separately authorised application operations.

## Recovery and repeated work

Persist an execution/action intent before issuing an external effect, and record
the returned evidence afterward. Use stable operation/action identities and
external idempotency facilities when the destination supports them. A missing
response after the external call is an uncertain effect, not permission to repeat.

After restart, restore durable records and identify interrupted attempts. First
query available authoritative outcomes through approved adapters. A valid durable
checkpoint may permit continuation without repeating completed work. Recheck
current authority, approvals, deadlines, and limits before continuing.

Re-executing capability work is another attempt: use a new request identity and
request unit, retain the intended operation identity where appropriate, and keep
the original deadline. Do not execute another unsafe attempt while the original
effect remains unresolved. Handlers without safe checkpoints use this explicit
new-attempt path rather than an automatic function restart.

## Shared allowance allocation

The original goal's agent is the authority already agreed in G18. Agreed flow:

1. Complete local request/policy checks before seeking a unit.
2. Ask the goal's agent for an allocation using a stable request identity. Bind it
   to the goal, requester, provider, operation, parent task, exact contract,
   immutable intended terms, and applicable deadline.
3. Allocate at most one unit for that identity/content in one durable local
   transaction. A repeated allocation lookup returns that allocation; changed
   content is a conflict. A lost reply cannot charge it again.
4. The provider verifies/claims the allocation online before accepting. Repeated
   verification for the same request returns the same binding. It cannot authorise
   another request, provider, contract, or set of terms.
5. Persist acceptance and task creation locally as in Q1. No transaction spans
   both hosts. Recovery reconciles an allocated/claimed unit whose acceptance
   acknowledgement was lost.

Avoid a circular fingerprint: bind the allocation to request intent excluding
the not-yet-issued allocation reference. Accepted terms then pin the final request
including that reference. Exact proof/authentication fields are Q3 work.

Issue the unit against the allowance before dispatch. Declines and failed or
uncertain delivery do not automatically refund it. An owner can explicitly raise
the limit while preserving used units. This conservative charging rule avoids
reissuing units whose remote use cannot be disproved.

Fresh goal-plan requests stop when pursuit is suspended or terminal. A previously
accepted task may still need permitted delegation to finish its original contract
after goal achievement or suspension. Allow only that recorded continuation,
within the original deadlines, remaining allowance, and each owner's current
permissions. It cannot create a new goal-plan branch. Goal failure, cancellation,
expiry, or security revocation blocks affected continuation and requests stopping.

## Pending and running capacity

Reserve a return-to-pending place before starting a task. New admission accounts
for both occupied pending places and outstanding return reservations. The actual
pending count never exceeds its configured limit, including when a running task
must pause for approval or recovery. Reservation capacity can cause an earlier
busy decline than the visible pending count alone would imply.

A running slot is not released merely because a worker loses contact. Release it
only after the local supervisor confirms a safe yield or stop. Keep the task's
deadline and cumulative counters unchanged. Remote execution that remains unknown
continues to consume its relevant shared concurrency reservation until reconciled;
a local slot and a remote-task reservation are different records.

This prevents silent capacity reuse. It does not promise progress for every
cyclic delegation chain or overloaded workload. Bound waits through the agreed
deadlines and allowances, and include saturated/delegated workloads in Q7 tests.

## Completion evidence

Q2 is closed at the design level. The [contract bundle](../../docs/contracts/v1/README.md)
now includes 14 execution/recovery record definitions alongside Q1. Offline checks
cover 18 valid and 29 invalid Q2 records, five capacity transitions, and 21 guard
examples across 18 execution transition rules. Q1 contract checks still pass.

The [execution design](../../docs/contracts/v1/execution-and-recovery.md) defines
record authority, exact intent fingerprinting, allocation/claim recovery, external
action evidence, cancellation, and capacity accounting. Product checks A52–A57
describe future implemented verification. None of these design checks launches a
worker, tests a container boundary, or proves distributed runtime behaviour.
Token/session proofs, physical packaging, numeric grace periods, retention, and
measured release criteria are specified by the completed Q3–Q7 designs; runtime
qualification remains pending.

## Primary guidance checked

- [Docker rootless mode](https://docs.docker.com/engine/security/rootless/).
- [Docker seccomp profiles](https://docs.docker.com/engine/security/seccomp/).
- [Docker resource constraints](https://docs.docker.com/engine/containers/resource_constraints/).
- [OWASP SSRF prevention](https://cheatsheetseries.owasp.org/cheatsheets/Server_Side_Request_Forgery_Prevention_Cheat_Sheet.html).

These sources inform the proposed controls. They do not establish that Mycelial
implements them or that containers provide complete protection against every host
or kernel attack. The restricted deployment requires implementation verification.
