# Trusted-process capability workers

Ticket [14](../../.scratch/framework-implementation/issues/14-trusted-process-workers.md)
adds local trusted-development execution. Select `profile = "trusted_process"`
and an operator-owned `worker_catalog` JSON path alongside `work_contract_profile`.
The restricted Linux profile remains unavailable until ticket 15. A Python
process with the same OS identity can independently access that identity's host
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
`WorkerClient.task(task_id)` and `WorkerClient.result(task_id)` or:

```text
mycelial task show --profile <owner-profile> --url <control-origin> --agent-id <id> --task-id <id> --json
mycelial task result --profile <owner-profile> --url <control-origin> --agent-id <id> --task-id <id> --output <new-private-file>
```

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
reclamation belongs to the retention ticket. No GitHub Actions validation is used.

The local Linux compatibility fixture puts the trusted runtime, supervisor and
worker/schema helper in one cgroup: 768 MiB, 2 CPUs, 128 PIDs and a 64 MiB noexec
tmpfs. The worker wrapper retains its 256 MiB address-space and 16 MiB file limits.
This combined fixture allowance is not the separate 256 MiB agent and 256 MiB
worker production-container layout. Ordinary service fixtures keep their existing
limits. The previous combined 256 MiB fixture was observed to be OOM-killed while
processing a staged result.
