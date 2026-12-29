# Trusted-process capability workers

Ticket [14](../../.scratch/framework-implementation/issues/14-trusted-process-workers.md)
adds local trusted-development execution. Select `profile = "trusted_process"`
and an operator-owned `worker_catalog` JSON path alongside `work_contract_profile`.
The Linux container profile is described in the [restricted worker guide](restricted-workers.md).
A Python process with the same OS identity can independently access that identity's host
resources; the minimal job context is not a host security sandbox.

## Install and activate

Install the handler's dependencies in the locked Python environment. An installed
script uses the job channel rather than printing application output to stdout:

```python
from mycelial.worker_channel import JobChannel

channel = JobChannel.connect()
channel.result(channel.input)
```

The catalog contains `version: 1` and at most 64 `handlers`. Each entry has:

- `registration`: the exact versioned `HandlerRegistration`, including a capability
  contract reference, identical input/output schemas, entrypoint alias and
  operator-selected launch-profile reference.
- `script`: an absolute path to an operator-owned, non-symlink regular Python file.
- `adapters`: a bounded list of exact installed protected-operation references.

For this process profile, `imageDigest` is `sha256:` followed by the SHA-256 of the
installed script bytes. It is not a claim about a container image. The script is
verified and copied into a fresh private job directory before loading; it is never
imported into the API process. Installation/profile choice is an operator action,
not peer input. Peers select only their exact immutable capability contract.

Compute `handlerRef` with `mycelial.policy.definition_reference(registration)` using
the specification's self-reference convention. Register the exact body with
`mycelial definition register --kind custom_handler --body <file>` and explicitly
activate its name/version/digest with `mycelial definition activate`. Both commands
also require the existing owner profile, URL, agent ID, command UUID and (for
activation) expected revision. Registration alone grants no execution permission.
The catalog is loaded at service startup; changing installed code requires a new
immutable definition and explicit activation. Exact security revocation still
fences a pinned running handler.

## Request constraints

`channel.constraints` holds the accepted request's constraints, or `{}` when the
request set none. The provider validated them against the contract's
`supportedConstraints` before accepting the task. They travel beside the
application input, never inside it: a request with constraints starts the handler
with a `constrained_input` frame (`{input, constraints}`), and a resumed
checkpoint's `checkpoint_input` frame carries an optional `constraints` member.
Without constraints both frames are unchanged. The restricted launcher receives
them in an optional `constraints` member of its launch body.

A handler applies constraints as limits that may only tighten the contract's own
maxima. The runtime itself still enforces `maxInputBytes` when staging artifacts.

```python
channel = JobChannel.connect()
max_rows = channel.constraints.get("maxRows", 10000)
```

## Staged artifact input

Ticket [55](../../.scratch/framework-implementation/issues/55-worker-artifact-input.md)
lets a trusted-process handler read received artifacts committed under
[ticket 54](artifacts.md#received-task-inputs). Install it by passing
`received=ReceivedArtifacts(...)` and `staging_root=Path(...)` to `WorkerStore`.
The staging root is an operator-provisioned private directory (mode 0700) on
local disk. With `received` installed, every requester-owned, digest-pinned
`ArtifactRef` in a task's input is a **required** received input, and the task
does not launch until each one is committed.

```python
from mycelial.worker_channel import JobChannel

channel = JobChannel.connect()
with channel.artifact(channel.input["artifactRef"]) as stream:  # read-only
    data = stream.read()
```

- **Prepare.** Inside the dispatch transaction, each input is resolved to its
  task-bound received object. Missing inputs are `received_input_missing`, and
  inputs belonging to another task don't resolve. Each input is checked against
  the job bound and expiry. The job's `completeBy` is capped at the object's
  deadline, and the local references are listed on the job's `inputRefs`. A
  checkpoint resume goes through the same checks.
- **Job bound.** The total of a job's staged inputs is at most 64 MiB,
  tightened by the contract's `supportedConstraints` `maxInputBytes` maximum
  and by the request's `maxInputBytes` constraint. Larger totals are
  `artifact_input_too_large`.
- **Agent budget.** `StagingBudget` holds at most `concurrent × 64 MiB` staged
  bytes (128 MiB by default) for the whole run, and requires that much free
  space plus a 4 MiB margin on the staging volume. Otherwise the job does not
  start (`busy` / `storage_pressure`). This is separate from the 16 MiB JSON
  staging allowance.
- **Copy.** Before any process starts, each input is streamed through
  `ReceivedArtifacts.open_for_task`. Every chunk rechecks the job session, the
  task binding and the task authority, and the copy must match its exact size
  and SHA-256. After copying and channel setup, the runtime checks current
  authority and the original monotonic deadline again immediately before
  process creation. A failed copy, withdrawn authority or elapsed deadline
  remains a never-started outcome, with staged input removed.
- **Layout.** The job root `staging_root/<jobId>` holds `job/` (the working
  directory, unchanged) and a sibling `artifacts/`. That directory is sealed
  read-only (files 0400, directory 0500) with a runtime-written manifest.
  `JobChannel.artifact(ref)` accepts the reference as the task input names it,
  or the job's local reference. It refuses anything else and exposes no path.
  The root is resolved before handler code runs, so `chdir` cannot redirect
  it. The end-of-stream digest recheck catches accidental change only: a
  same-user trusted process could rewrite both file and manifest. This is not
  isolation.
- **Cleanup.** The job root is removed on completion, failure, stop, expiry
  and failed staging. A cleanup failure never replaces the job's outcome; the
  root is retried later. `interrupted()` (called from `poll()`) removes roots
  that are neither in use by this process nor an active session of this
  runtime, so roots left by a lost runtime are reclaimed. Symlinks are
  unlinked, never followed; regular files and names that are not UUIDs are
  left for the operator. The sweep can remove an orphaned process's input
  while that process is still running; the trusted profile does not claim to
  stop orphaned same-user processes.
- **Broker.** Received inputs are readable but never forwardable. Protected
  operations accept only the context's `allowed_content_refs` (registered
  inputs), no longer anything in `job["inputRefs"]`.
- **Restricted profile.** Not supported yet. A task with received input and a
  container handler is refused at prepare time with
  `restricted_artifact_input_unavailable`, and `JobChannel.artifact` refuses
  inside restricted channels. Ticket
  [56](../../.scratch/framework-implementation/issues/56-restricted-artifact-input.md)
  owns the launcher upload API and `/input` staging.

The installed compatibility seam is exercised by
`tests/integration/test_worker_artifact_input_postgres.py` with
`MYCELIAL_WORKER_INTEGRATION=1` on Linux. It uses real authenticated work and
original-authority services, the real received-artifact store and supervised
processes. The artifact receiving transport is installed by the harness; this
does not add an artifact-ingress HTTP route or qualify restricted execution.
The local multi-database cohort uses `MYCELIAL_FIXTURE_DATABASE_MIB=512` after
the original 256 MiB database fixture was OOM-killed. This bounded test option
also accepts 256 or 1024; omission preserves the 256 MiB default. Product
deadlines, permissions and deployment sizing are unchanged.

## Runtime and broker boundaries

Before dispatch the executor checks current identity, membership, owner policy,
accepted approval where applicable, exact handler/contract/schema identity, input,
retention, disk/storage limits, and original/tightened deadlines. It durably records
one job and expiring opaque session per task and moves pending capacity into running
and return reservations before starting a process. The current implementation is
a bounded compatibility executor; ticket 16 owns fair readiness scheduling.

Workers receive their input over a bound stream, with no inherited environment,
agent/DB credentials or container-control handle. The runtime retains the opaque
session secret. Each four-byte big-endian length precedes strict UTF-8 JSON, capped
at 1 MiB. Per-direction sequence numbers start at zero. Wrong jobs/generations,
replay, malformed/truncated frames and stray stdout fail the execution. Larger
JSON values use digest-checked opaque references inside the private job directory;
symlinks and caller-selected paths are rejected. Framework-managed staging has an
aggregate 16 MiB allowance, serialized across both channel directions; consumed
staged files are removed. Results are bounded at 16 MiB,
stderr is discarded with a 64 KiB bound, and action traffic is limited to 20/s
with burst 40. Synchronous action processing admits only one action at a time.

`JobChannel.action()` accepts only `actionKey`, `adapterRef`, `path`, and
`parameters`. It invokes `ProtectedBroker` with runtime-derived session/context,
never authority asserted in a frame. The service's installed operation registry is
empty by default and denies all actions. The scoped Python compatibility harness
may install a reviewed `OperationRegistry`, `BrokerHttp`, and secret resolver into
`WorkerStore.broker`, using `context_authority=workers.context` and
`worker_sessions=True`. Credentials remain in the broker. The normal broker still
checks exact destinations, current membership/policy/approvals, and durable intent
before dispatch. This does not enable arbitrary peer destinations or automatic
repetition, nor replace the original-authority disclosure path for peer transfers.

The separate supervisor enforces the original deadline even if the runtime exits.
It observes the supervised process, kills its process group on channel closure or
expiry, and bounds files/crash dumps in the worker wrapper. Linux address-space
limits are applied in the wrapper; these process controls do not establish the
restricted Linux isolation profile. Unknown supervisor stopping retains capacity.

## Progress, results and restart

Use the existing peer task-status SDK for requester-visible progress. Owners use
`WorkerClient.tasks()`, `WorkerClient.task(task_id)` and `WorkerClient.result(task_id)` or:

```text
mycelial task list --profile <owner-profile> --url <control-origin> --agent-id <id> --limit 25 --json
mycelial task show --profile <owner-profile> --url <control-origin> --agent-id <id> --task-id <id> --json
mycelial task result --profile <owner-profile> --url <control-origin> --agent-id <id> --task-id <id> --output <new-private-file>
```

`task list` gives the tasks in identifier order. A page can hold fewer tasks than the
limit; use `--cursor` with its `nextCursor` until there is none.

These call the specified owner task/result routes with fresh DPoP proofs. Result
bytes are never returned merely because a caller knows the task ID; expired
content is unavailable. The CLI exclusively creates a mode-0600 output file.
Provider execution, output-schema validation, and requester validation are
separate fields. A schema-invalid output may have completed execution. Missing
requester validation remains `unverified`; a transient schema-check failure remains
`pending`. Recording a late result does not change an expired task into completed.

Results and stop evidence survive runtime restart. Restart revokes old sessions,
marks interrupted jobs `recovering`/`unknown`, and retains their reservations.
Neither a lost reply nor restart starts another job. Replacing a local channel
increments its durable generation and immediately invalidates the old session.
[Cancellation and expiry](cancellation.md) now expose independent stopping and
effect observations. Push-style `task.report` remains unavailable; use authorised
task reads. Checkpoint continuation, distributed reconciliation,
and artifact streaming/cleanup remain later tickets. Restricted Linux execution
uses the separate [launcher guide](restricted-workers.md).

Migration `0011_workers` is forward-only. Stop services, back up, migrate with the
operator role, apply the explicit runtime grants, then restart matching builds.
The worker result allowance is reserved before launch; physical cleanup/accounting
reclamation belongs to the retention ticket.

The local Linux compatibility fixture puts the trusted runtime, supervisor and
worker/schema helper in one cgroup: 768 MiB, 2 CPUs, 128 PIDs and a 64 MiB noexec
tmpfs. The worker wrapper retains its 256 MiB address-space and 16 MiB file limits.
This combined fixture allowance is not the separate 256 MiB agent and 256 MiB
worker production-container layout. Ordinary service fixtures keep their existing
limits. The previous combined 256 MiB fixture was observed to be OOM-killed while
processing a staged result.

## Retained input, result and checkpoint bounds

Ticket 29 records the first actual task-input receipt separately from admission
metadata. A deferred input's clock starts at its first authenticated delivery;
transport retries never restart it. Current local input policy can only shorten
the inherited original-owner expiry. Expired data denies fresh worker actions
and dispatch, while the existing stopping protocol independently tracks whether
execution actually ceased and whether uncertain reservations can be released.

Worker results have a durable first-creation time and separate result lifetime.
Their expiry is no later than the current task-input bound or any registered
broker response copied by the worker. Checkpoint evidence uses the knowledge
lifetime from its original `createdAt`, with those same earlier source bounds.
Reads and continuation recheck current policy and original sources after restart.
Missing lifetime/provenance metadata quarantines content; absence never proves
non-execution or creates a fresh retry allowance. Retained late results can be
read for expired tasks only while their content/source lifetime and current owner
authority permit; storing a result never reopens the task or goal.

An installed application may supply `WorkerStore(input_refs=...)`, a bounded
read-only resolver in the existing authority transaction. It returns already
registered references whose canonical bytes equal the actual accepted input,
whose original-origin lineage covers the accepted task provenance, and whose
minimal-control retention consent remains valid. The worker cannot register its
own JSON under owner credentials or introduce different bytes through a digest.
The job pins these references and rechecks them at every guarded action. Pure
capability execution keeps an empty reference set by default; protected action
proposals require `parametersRef` and fail closed without permitted registered
parameters. Production application wiring remains explicit.

Physical cleanup and its owner reports remain the separate ticket 29 cleanup
boundary. These read/use guards do not claim physical erasure of storage or copies.
