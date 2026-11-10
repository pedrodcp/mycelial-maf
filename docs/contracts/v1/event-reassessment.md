# Durable event reassessment

Ticket 22 implements the event slice of A21, A22, A26, A27 and A46. Owner event
publication remains `POST /v1/owner/agents/{agentId}/events` on the public listener
with `owner:event:publish`. Peer publication uses
`POST /v1/agents/{agentId}/events` on the public listener with
`peer:event:publish`, a registered agent, fresh online membership for both peers,
and an exact operator-installed principal/source/type/version payload-schema grant.
Network-service membership hints retain that latter path on the **control** listener
and their independent `network:membership:publish` role. Peer publication cannot
use that control role or the owner-management audience.

`DeliveryClient.publish_event` and `publish_peer_event` validate typed submissions
and bind receipts to source/event/type/content. The existing `mycelial event`
owner command uses the former. Every business retry uses a fresh DPoP proof while
returning the original durable receipt for identical semantic content; changed
content conflicts. A receipt establishes persistence, never permission or execution.

## Installed controller seam

`GoalController(PlanningStore(...), owner_identity, needs_revision=...)` is an
explicitly installed compatibility consumer. It is not decoded from HTTP or peer
content. Production domain observation/check adapters and default service-loop
activation remain unavailable; installing a source does not activate a controller.
An installer uses owner-authorised `watch` and `subscribe` to bind a goal to a
bounded periodic interval and exact registered publisher/source/type/version.
There are at most 64 subscriptions per goal and 64 goals per source/type grant.

The installer calls `ingest` and `tick` at least once a second and after reconnect.
Each call is bounded: ingestion handles one event and at most 64 targets; a tick
schedules at most 25 due goals and evaluates one. `tick(goal_id)` optionally selects
one goal for evaluation. The existing generic `DeliveryCoordinator` must not also
consume this consumer's event inbox. Notifications are only hints: both methods
read durable state and require no retained notification or in-memory queue.

The assessment adapter performs only bounded local SQL. It receives a goal and
its current immutable plan, reads current trusted facts, and returns a strict
boolean indicating whether an actual revision attempt is required. The default
only attempts initial planning when there is no active plan. Domain-specific
relevance, source-revision/precedence and current-evidence rules belong in installed
adapters; event payloads and occurrence times are not authoritative observations.
An event grants no policy or data permission. The existing planner, decision,
requester, disclosure and budget guards still decide every subsequent operation.

Individual event payloads remain in the durable inbox; separate associations link
each relevant receipt to its evaluation. Only pending scheduling wakeups coalesce.
Expired and unsubscribed events are processed without scheduling work. An
unchanged assessment commits without issuing a work request or spending a revision.
Serialisation uses the same authority/storage fence as goals, planning, activation
and request allocation. Suspended and terminal goals finish their checks without
resuming pursuit. Rechecks preserve deadlines and cumulative counters.

## Revision and crash invariants

A required revision reserves its allowance **before** planning. Each evaluation
can charge at most one root alternative; failure remains spent and subsequent
scheduled checks may try again within the remaining allowance. The unique
persistent evaluation/attempt binding survives lost acknowledgement and process
loss. Interrupted charged attempts close as obstacles after their deadline; the
same event cannot create a replacement attempt. Assessment failure rolls back
without consuming the pending evaluation. Activation commits its processing marker
and goal/plan update in the same transaction.

The previous active plan remains current while a candidate is computed. Activation
rechecks current authority, method definitions, conditions and the latest prepared
work under the common lock. Prepared/accepted/uncertain steps and their transitive
dataflow/parent context must remain identical. Their exact operation, artifact,
contract, deadlines, requester checks and reservation state are retained in the
new revision. Changing/removing such work rejects activation; it never assumes
remote cessation. Unstarted independent steps can change through approved methods.
No plan revision mutates an accepted contract, refunds usage or issues a new work
request merely because it was activated. Superseded sessions remain usable for
observation/reconciliation; only the current active session may dispatch fresh work.

The forward `0017_reassessment` migration retains event associations and evaluation
identities and permits the same operation/check identity in immutable plan history.
Reapply explicit runtime grants after the operator migration. Payloads stay outside
the control schema; the new records are charged against existing storage quotas.
There is no downgrade that discards spent/uncertain records.

Root satisfaction/failure, standing-goal renewal, production evidence selection,
whole-deployment Linux security, reference workloads, soak and release qualification
remain owned by later tickets. Component tests do not establish those gates.
