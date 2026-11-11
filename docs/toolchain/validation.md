# Pinned requester validation

Ticket [27](../../.scratch/framework-implementation/issues/27-requester-controlled-validation.md)
adds an installed compatibility consumer of the bounded decision runtime. It
preserves provider completion, schema conformance and application validation
separately. A passing check establishes only the criteria it tested.

An installed requester adapter calls `ValidationStore.pin` with its approved
contract/output schema, exact task/result identity, requester-approved criteria,
activated validator reference, execution/stopping observations and deadline.
Result and evidence must be locally retained bounded JSON with original authority
metadata and explicit minimal-control retention consent. File parsing and remote
retrieval belong in separately authorised restricted adapters; this store never
interprets a URL, path or executable supplied in content.

The returned binding digest must be retained in the dependent step's installed
wiring **before** dispatch. `step_evidence(connection, validation_id, digest)`
fits `PlanningStore.evidence`; the installed callback selects the exact pinned
validation for its goal/step. It rechecks evidence identity, availability, expiry,
validator activation and the installed live-context guard in the dispatch
transaction. Provider completion cannot substitute for a successful check. A new
check/criteria version needs a new binding and an explicit reviewed dependency
change; it never overwrites the old journal. No built-in retry/fallback dispatch
is added: WorkRequester/PlanningStore retain policy, budgets, retry safety and
original deadline checks. Validation never changes a goal lifecycle.

Configure `DecisionStore` with an installed goal/task context guard and a
restricted `WorkerCatalog` plus mTLS `LauncherClient` in supported Linux execution.
No worker can install code or obtain protected-action adapters. Each invocation
uses the existing two-second validator limit and separate decision pool (at most
two slots). The compatibility test harness also exercises explicit trusted
process handlers; these runs do not establish isolation qualification.

`execute` journals an unverified spent invocation before launch. A completed
rejection cannot be rerun for that binding. After a transient execution error,
one explicit local retry is allowed only with independently observed stopping,
current authority and evidence. Invalid output and declared unverified results
remain unverified. Admission errors and interrupted orchestrators cannot acquire
an automatic retry. Existing decision-job reconciliation can establish stopping,
but does not replay a validation. Unknown stopping keeps the decision slot.

Migration `0022_validation` stores immutable binding digests in control storage
and private criteria/attempt journals in payload storage. Default control-only
backups therefore cannot restore correctness evidence. The journal's deletion
boundary is the earliest source retention deadline; runtime reads and dependency
consumption fail closed after expiry. Scheduled physical cleanup remains ticket
29. Raw values and exception text are excluded from owner inspection. Validated
bounded worker reason codes remain owner-private under the same retention.

Owner inspection uses the existing authenticated, online identity boundary:

```sh
mycelial validation list --profile owner.json --url https://agent.example/ --agent-id UUID --json
mycelial validation show --profile owner.json --url https://agent.example/ --agent-id UUID --validation-id UUID --json
```

`ValidationClient.read` and `.validations(PageRequest(...))` expose the same
bounded metadata through `GET /v1/owner/agents/{agentId}/validations`. There is no
HTTP pin/execute endpoint and no peer can supply requester-trusted evidence.
All reads require the provisioned owner and `owner:records:read` scope.
