# Root outcomes and owner work controls

Ticket 23 implements the root-goal slice of A10/A26–28/A32–35/A50–51. Goal pursuit,
provider execution, requester validation, descendant stopping and external effects
are separate records. Finishing plan steps never establishes root satisfaction.

## Trusted outcome seam

An installer constructs `GoalOutcomeStore(planner, evidence=...)` and optionally
passes it as `GoalController(..., outcomes=...)`. Events/periodic checks then evaluate
root criteria before another plan attempt. HTTP/peer content cannot install these
adapters or submit an outcome. Production domain evidence/observation integrations
and requester validator selection remain separately gated.

The SQL-only evidence adapter returns `GoalEvidence`: minimised authorised facts,
up to 64 unique artifact context references, an established freshness bound and
whether an independent permitted planning path remains. It must establish original
authority, retention, provenance and ordering; a peer timestamp, result reference or
provider completion is not such proof. References grant no artifact access. The
framework bounds/validates data and projected record growth, hashes inputs, and
never puts raw facts or custom error text in the control ledger.

The original goal type and its exact satisfaction/failure check references remain
pinned. Security revocation still prevails. At most eight declared `goal_check`
handlers run through the existing decision-only worker boundary, outside SQL
transactions, with the independent one-second execution bound. A complete root
assessment also obeys the owner planner window, evidence expiry and goal deadline.
All satisfaction checks must match. Any confirmed declared terminal-failure check
ends pursuit as failed, independently of whether the desired state also happens
to be satisfied. Missing/error evidence remains unknown; non-match is distinct
from execution error and does not alone imply definitive failure.

`control.goal_check_runs` persists invocation IDs, exact check/evidence identities,
status and typed outcomes before execution. Unchanged completed rejection is
reused with its original check time; re-receipt or a later expiry does not refresh
it. Interrupted/errored checks remain unknown until new relevant trusted context,
not an automatic rerun-until-success loop. Decision-worker stopping/capacity
reconciliation remains independent. Current owner authority, goal revision,
original definitions, facts and deadlines are rechecked at consumption. The final
outcome write has a database-clock deadline predicate; expiry wins if cleanup
crosses that boundary. Terminal goals never reopen from later evidence.

A finite satisfied goal becomes achieved, including while explicitly suspended;
that does not resume dispatch. A standing goal reports satisfaction and retains
its pursuit/suspension lifecycle. No-progress obstacles are recorded as blocked;
independent permitted progress may keep a partly obstructed goal active. Clearing
an outcome blocker preserves unrelated blockers, limits and cumulative usage.
Explicit suspension still needs an owner resume command. Standing renewal remains
owned by ticket 24.

## Durable root work controls

Achievement/suspension close unanswered original goal-plan requests while valid
accepted work may finish. Failure/cancellation/expiry additionally persist stop
intent for unfinished accepted work. Goal transitions and local closure share the
existing authority/storage fence. Each prepared root attempt is fenced, even if it
has not allocated a request unit yet. Resume cannot revive an old closed request
or allocate a new unit for it. No cumulative usage or spent approval is refunded.
An observation created before dispatch is refreshed from the durable local claim
before owner reads or closure decisions; an earlier `not_sent` snapshot cannot
suppress cancellation of a subsequently dispatched, uncertain request.
After owner resumption, a separately authorised retry may create a distinct
request/unit under the existing safety, policy, approval, deadline and budget
checks. That authorisation never reopens or resends the original closed request.

`GoalWorkTracker` processes a rotating batch of at most four original attempts.
The service installs it when its existing work/peer configuration is present;
reconciliation has its own bounded driver so offline peers do not stall admission.
The same coordinator generation fences its SQL phases. Installed compatibility
callers can supply the finite authenticated peer/root clients explicitly. No wire
field selects an address, credential or authority. A request without a durable
local dispatch claim needs no remote decision query; that does not claim that no
metadata disclosure or accounting happened.

Withdrawal and cancellation envelopes have stable IDs and are persisted before
I/O. A delivery receipt is only receipt. Exact authenticated provider decisions
establish non-acceptance or actual task identity. Acceptance races stay visible;
achievement/suspension do not turn a withdrawal into automatic cancellation of
valid accepted work. Cancellation propagates through the provider's existing
child-control mechanism. A parent stop does not confirm child stopping. Offline
providers/authorities preserve uncertainty and capacity rather than inventing a
confirmed stop or rollback.

`control.goal_work` retains safe per-request metadata and two bounded stop
messages. It uses the existing 32 KiB work-attempt control reservation: two 12 KiB
search/attempt bounds plus at most 4 KiB status and two 1 KiB envelopes. Stopping
therefore does not need new ordinary admission/storage. Goal definitions retain
the initial 12 KiB cap; the existing 16 KiB goal reservation allows up to 15 KiB
for final evidence/status growth, leaving fixed metadata headroom. Outcome batches
charge their encoded check/reference size plus fixed overhead.

## Owner API, SDK and CLI

- `GET /v1/owner/agents/{agentId}/goals/{goalId}/work` requires
  `owner:records:read`, uses bound pagination, and returns `GoalWorkPage`.
- `POST .../goals/{goalId}/work/{requestId}/commands` requires the separate
  `owner:task:manage` scope and a `GoalWorkCommand` with stable command ID/current
  local control revision. It requests cancellation of a known task, including
  after achievement; it never changes the root lifecycle or claims cessation.
- `GoalClient.work` / `cancel_work` and `mycelial goal work` / `cancel-task` use
  those same typed boundaries. Responses bind the exact root/request/provider;
  ordinary peer credentials cannot manage owner records.

`GoalWorkRecord` distinguishes the request decision, withdrawal, cancellation
intent/observation, provider lifecycle/progress, descendant stop aggregate and
per-task external effects. A provider revision cannot regress; independently
computed effect/child observations are tracked separately from its task core.
Availability is reconciliation availability, not execution permission. Observation
times are retained for unchanged snapshots rather than refreshed on every poll.
A per-task `externalEffectState=none` makes no claim about the whole delegation tree.

Late completed tasks and result references remain inspectable without reopening
a terminal root or creating another plan/request. Existing authorised provider
owner task/result APIs retain actual result bytes and explicit task controls;
remote artifact transfer and production requester validation remain tickets 26–27.
No public route silently fetches a response-selected URL or copies raw results.

## Migration and qualification

Apply forward migration `0018_goal_outcomes` and refresh explicit runtime grants.
No downgrade may discard checked outcomes, spent identities or uncertain stop
intent. Local trusted-process workers and synthetic evidence adapters establish
component compatibility, not Linux host isolation or release performance. The
composite fixture explicitly selects a ten-second assessment window and a
90-second work acceptance window; reference defaults remain unchanged. Full
supported topology/security/workload/soak/release gates remain pending.
