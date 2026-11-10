# Decision extension profile v1

Ticket 20's approved additive profile extends `HandlerRegistration`, `WorkerJob`
and `JobSessionRecord` with explicit `adapter` and `ranker` roles. Installation is
an operator action. Existing owner definition registration/activation API, SDK and
CLI pin the complete semantic handler digest, image/code digest, entrypoint alias,
I/O schemas and launch profile. Registration alone never activates executable code.

| Role | Fixed output definition | Execution seconds | Error outcome |
| --- | --- | ---: | --- |
| `policy_check` | `PolicyCheckOutput`: allow/deny/require_approval, safe reason and optional bounded evidence | 1 | deny |
| `planning_condition`, `goal_check` | `ConditionCheckOutput`: matched/not_matched/error and reason | 1 | error; no satisfaction |
| `planner` | `PlannerOutput`: 1–64 typed `PlanStep` proposals | 2 | error |
| `adapter` | `AdapterOutput`: exact adapter reference, path and parameters | 2 | error |
| `ranker` | `RankerOutput`: ordered candidate identities | 2 | error |
| `schema_validator`, `result_validator` | `ValidatorOutput`: passed/failed/unverified and reason | 2 | unverified |

The fixed schemas in `protocol.schema.json` reject additional properties. An
application schema can only tighten them. Inputs and decision output are at most
64 KiB; channel/staging/log limits still apply. A ranker must return a permutation
of at most three already eligible candidate IDs, including candidates without
history. An adapter must resolve an exact installed `OperationRegistry` manifest,
remain in its registered destination path family and satisfy its parameter schema.
Neither result establishes live eligibility, disclosure or work-action authority.

`decisionSeconds` can tighten the role's reference execution bound. Trusted channel
initialisation and isolation checks have at most five seconds of startup. The
trusted wrapper reads/stages input and emits the first `ready` frame before loading
the handler. The independent supervisor starts the execution timer on that frame;
later `ready` frames fail. Absolute context/session deadlines remain upper bounds.
The supervisor enforces the timer even if the runtime disconnects. Stopping can
add the existing bounded cooperative/forced-stop grace; timeout is never success.
Schema validation uses the existing separately bounded helper (five seconds per
check); a deadline or authority failure during validation discards the decision.

Decision sessions have only `job:input:read` and `job:result:write`. The schema
rejects decision work-action scope. Both runtime runners and the launcher reject
decision action frames, including accidentally supplied callbacks. The restricted
Linux wrapper retains no network, credentials, host mounts or engine socket and
enforces 1 CPU / 256 MiB / 64 processes. A trusted same-user development process
is functional compatibility, not a host security boundary.

## Installed execution boundary

`WorkerCatalog.decision` selects exact operator-installed definitions independently
of capability handlers. Decision catalog entries have no action adapters or
capability contract. `DecisionStore` requires an installed application-context guard;
that guard must establish the exact current context, identity/membership where
applicable, deadlines, input permission and operation-level attempt allowances.
Input must be explicitly minimised JSON. There is no secret-handle resolver.
Do not send secret values just because an application schema would accept them.

`DecisionStore.execute` spends one stable invocation UUID before launch under
the same PostgreSQL authority lock as owner activation/revocation. It reserves at
most two decision slots, tightened by current owner limits, independently of
capability/control capacity. This profile performs one execution per invocation,
with no automatic retry. Reusing an invocation fails even after completion/restart.
Higher-level planner and requester-validation attempt accounting belongs to
tickets 21/27; changing a UUID is not permission to reset those limits.

Every guard rechecks exact current handler activation and the installed context.
The result is checked again under the activation lock before being returned.
Typed output remains a proposal: a plan is not executed, a condition is not itself
goal achievement, and a validator does not write task status or requester trust.
The installed consumer applies the relevant current security checks when using it.
Owner/peer text cannot install code or mutate activation, policy or tool authority.

`DecisionStore.evaluate_policy` is an installed compatibility consumer. It runs at
most eight required installed policy checks outside transactions, then rechecks
the original policy revision, every exact activation and the context. Required
errors deny; an allow cannot override a denying rule, absent permission or an
approval requirement. Existing broker/admission paths continue to deny custom
checks until their respective integration consumes checks with its transaction-local
dispatch authority. No generic peer endpoint can launch decision workers.

## Persistence and recovery

Apply migration `0015_decisions` and refresh explicit runtime grants before the
matching build. `control.decision_jobs` retains safe job/session metadata, holder,
spent invocation and occupancy. Inputs/results are transient, never stored in the
control ledger. Stopping uses existing typed `control.worker_evidence` records.

Closed sessions cannot be reused. A new runtime holder cannot authenticate an old
session or relaunch its invocation. Unknown stopping keeps capacity occupied.
`DecisionStore.reconcile` asks the authenticated launcher to close the exact stable
job, including a delayed or never-started launch, and releases only on independent
stopping/launch-closed evidence. An unavailable launcher or a development process
without independent evidence retains its slot. Do not delete ledger records to
recover capacity; forward-compatible rollback must preserve spent IDs and uncertainty.

This ticket qualifies installed compatibility components. Goal lifecycle,
planning/reassessment, requester validator trust selection, ranker integration,
full deployment/workload/soak and release qualification remain their owning gates.
