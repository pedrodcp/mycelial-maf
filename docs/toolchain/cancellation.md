# Cancellation and expiry

Ticket: [17 — Cancel and expire work with stopping evidence](../../.scratch/framework-implementation/issues/17-cancellation-and-expiry.md).

The owner can request cancellation with `WorkerClient.cancel` or
`mycelial task cancel --profile PROFILE --url CONTROL_ORIGIN --agent-id AGENT
--task-id TASK --expected-revision REVISION --command-id COMMAND --json`.
Use the revision from `task show`. The command ID binds the entire command;
repeating it returns its original response, while changed content or a stale
revision conflicts. A new read shows subsequent stopping evidence.

An authorised requester sends the versioned `task.cancel` envelope through
`WorkClient.deliver`. No input disclosure receipt is needed for this control
message. The provider checks the recorded requester/task relationship; knowing a
task ID grants no authority. Owner controls use `owner:task:manage`; peer messages
need `peer:message:deliver` and `peer:task:cancel`. A peer receipt means delivery
was recorded, while the owner command's 202 reports the task snapshot at commit.
Neither acknowledges confirmed cessation. An already completed/failed task keeps
its outcome; missing or unrelated tasks return the safe missing-record error.

Cancellation is recorded under the same lock as worker preparation, input and
broker claims. New worker/broker actions and late input are denied immediately.
Pending work is confirmed never-started by the runtime only after it verifies
there is no launch intent under that lock. A prepared job retains its stable
identity and cannot be dispatched after the stop intent. Local execution remains
reserved until its supervisor attests exit. Missing stop evidence is unconfirmed,
retains running/return reservations, and survives runtime restart without replay.

The trusted-process supervisor signals the child process group, waits at most
five seconds, then forces stopping and inspects exit. A separate runtime authority
watcher can stop a supervisor even when its input channel is blocked. The
restricted launcher has the same independent authority watcher and retains its existing five-second cooperative plus five-second
force/inspection budget. Its certificate-bound `close` control closes a stable job ID before delayed launch,
even when the runtime has not received a session token. Both supervisors enforce the original deadline while
the runtime is down. This does not turn trusted-development processes into a
host sandbox. Restricted worker confinement still requires the supported Linux
launcher and effective rootless engine checks.

Read each independent observation:

- `lifecycle` records the task outcome. Expiry remains expiry after stopping.
- `executionObservation` records local execution; a missing connection is unknown.
- `cancellation.state` records requested, confirmed or unconfirmed stopping.
- `cancellation.childrenStopState` is independent of local execution evidence.
- `externalEffectState` is `none` when no action has a dispatch claim, otherwise
  conservatively `unknown`. HTTP success or local stopping never implies rollback.

Waiting for input, approval or capacity uses the fixed accepted deadlines.
Expiry blocks further actions and requests stopping; late input/results cannot
refresh or reopen the task. Cancellation winning a completion race suppresses a
new result publication. A result committed before cancellation keeps its finished
outcome and any possible external effects.

Delegation dispatch remains unavailable until ticket 19; there are currently no
executable recorded child tasks at this boundary. Existing child uncertainty is
preserved and prevents confirmed cancellation; local evidence never fabricates
remote cessation. Ticket 19 must integrate propagation to its recorded children.
Goal-plan cancellation propagation, checkpoint/external reconciliation, retention,
full deployment, workloads and release qualification keep their owning gates.

No migration or dependency change is required. Deploy the matching launcher before
API/SDK builds and contract bundles. Rollback requires a cancellation-aware runtime:
older builds can ignore requested stops on still-open tasks. Preserve launch
intents/tombstones, action ledgers and all uncertain reservations. Exact local commands, configuration, outcomes and skipped checks
belong in the feature PR and ticket evidence; component results do not qualify a
release.
