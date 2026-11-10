# Bounded accepted-task delegation

Ticket [19](../../.scratch/framework-implementation/issues/19-bounded-delegation.md)
extends the installed requester boundary. Delegation starts from a trusted opaque
session bound to an actual local accepted parent, permitted registered content,
operation and fixed deadlines. `WorkSearchScope.parent_task_id` and
`WorkRequester(parent_work=...)` cannot be constructed by a wire/worker caller.
The planner and generic worker delegation adapters remain gated by their tickets.

```text
accepted parent + retained original provenance + current local policy
  → exact discovery + original-authority bookkeeping consent
  → original root's charged unit and shared outstanding reservation
  → current online parent/ancestor state and membership
  → original-authority recipient claims + receiving owner's admission
  → independent delivery, acceptance, execution and stopping observations
```

The root obtains current parent state from operator-configured HTTPS endpoints,
not URLs in received references. Each accepted ancestor must remain open and
permitted; the whole observation expires after five seconds. Token acquisition and all ancestor HTTP reads share the same monotonic five-second
deadline. Exact caller/binding authority is checked before this I/O. The root checks its
own recorded allocations and exact accepted terms. Missing endpoint, stale
membership, unavailable authority or missing acceptance evidence blocks new work.
A retained acceptance observation alone is insufficient.

The original goal is depth zero; its first provider is depth one. An accepted
provider may not recur in its own descendant chain. The original goal agent can
provide a child if it is not already an accepted provider in that chain. Siblings
can use the same provider. Traversal also has a defensive 64-ancestor bound, matching
the maximum configured peer set. Every child retains the original root, consumes
one original request unit, and reserves one original outstanding place. No fresh
child budget is created. Children cannot extend the parent's completion deadline;
acceptance/input windows fit inside that fixed completion boundary.

Limits tighten through root, ancestor and receiving-owner profiles. A claimed
allocation carries its inherited profile; admission pins effective numeric limits
in `control.task_limits`. The receiver checks the root-issued depth against its
own tighter depth limit before acceptance. Current policy can tighten these again. Increased policy
limits cannot widen a previously accepted inherited profile. Previously accepted
tasks without that evidence remain executable under existing guards but cannot
start delegation. Original root suspension/achievement can permit accepted-task
continuation; failure, cancellation and expiry block it. Goal control propagation
itself retains its later owning tickets.

`OriginStore.register_task_derivation` is an installed owner ingestion seam. It
reads provenance from the actual accepted task, preserving origins from initial
metadata and later input, and clamps retention to their earlier deletion bounds.
The requester rejects an artifact missing any such origin. It still requires each
original authority's current permission for the exact content, action, recipient
and purpose. Local consent or a root unit grants no disclosure permission.

## Progress and stopping

```sh
mycelial task children --profile OWNER_PROFILE --url OWNER_CONTROL_ORIGIN \
  --agent-id AGENT_UUID --task-id PARENT_TASK_UUID --json
```

`WorkerClient.children(parent, limit=25, cursor=...)` returns 25 safe child control records by default (maximum 100) and an opaque
`nextCursor` bound to the caller, network and parent resource. Only the parent's owner can use this surface.
Immediate requesters and the original root may read bound request/task control
state; neither gains access to raw input/results. Only the original root may read
the parent-authority projection. Sibling/unrelated identities gain no relationship.

The service's rotating reconciliation driver reads four children per batch,
retaining every candidate/retry attempt. Before stopping I/O it persists a stable
withdrawal or cancellation message. A bounded durable withdrawal tombstone also
fences an original request that arrives later; exact retransmissions remain
idempotent. Tombstones and their receipts consume both per-publisher and global
storage quotas. An unknown acceptance is withdrawn; if later
found accepted, cancellation targets the real provider task. Cancellation, expiry
and known policy/membership restrictions propagate recursively through each
provider's recorded children. A delegated provider independently checks restrictions
when a suspended requester cannot deliver another stop message.

Local supervisor evidence releases local physical slots only. A parent with an
unreachable child remains `childrenStopState=unconfirmed`, even if its own local
work never started or stopped. Declined/withdrawn/expired-before-acceptance decisions
and independently settled tasks close child records. A local dispatch claim that
never existed can close an unsent child after the parent is fenced. Results and
external effects are not rolled back.

`AllocationClient.reconcile(unit)` asks the root to obtain its own provider evidence;
callers cannot assert an outcome. Shared reservations remain held for unknown
acceptance or unsettled execution/descendants. The installed owner compatibility
method `AllocationStore.outstanding(owner, goal)` reports their count, never a
portable capacity permit. Provider stopping observations remain separate if the root is unavailable; the
driver keeps retrying root reconciliation. Released reservations do not refund
charged request units.

## Installation and validation boundary

Apply `0014_delegation` with the operator migrator and update explicit runtime grants
before deploying the matching runtime/SDK. This includes SELECT/INSERT/UPDATE on
`control.publication_usage` for agent withdrawal accounting; migration alone does
not update an existing runtime role. Keep root, provider and original-authority
endpoints and least-privilege peer scopes provisioned explicitly. Do not remove
lineage, spent units, historical stop messages or uncertain reservations on rollback.
Downgrades that discard this evidence are unsupported.

Validation commands, environments, original failures, acceptance mapping and
remaining gates are recorded in the ticket Answer and PR evidence. Local real
PostgreSQL/Keycloak/TLS compatibility does not qualify full rootless deployment,
workloads, soak, hosted CI or a release. No hosted Actions are used.
