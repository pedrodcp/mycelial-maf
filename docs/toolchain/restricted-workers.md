# Restricted Linux capability workers

Ticket [15](../../.scratch/framework-implementation/issues/15-restricted-linux-workers.md)
adds a host user launcher for `profile = "restricted_linux"`. The same owner
activation, input validation, durable dispatch, live authority, protected broker,
output schema checks and owner result routes described in [workers](workers.md)
apply. The agent and worker receive no engine socket or launcher server key.

## Operator installation

Use a dedicated unprivileged supervisor account with a rootless Docker Engine
28+ patched compatible release, cgroup v2 and systemd. Delegate CPU, memory and PID
controllers to that account. Docker can ignore resource flags when rootless
delegation is missing; readiness runs a real image probe and rejects this state.
See Docker's [resource-limit documentation](https://docs.docker.com/engine/security/rootless/tips/#limiting-resources)
and [rootless limitations](https://docs.docker.com/engine/security/rootless/troubleshoot/#known-limitations).
This profile shares the host kernel and makes no AppArmor or VM isolation claim.

Install the locked framework in `/opt/mycelial/.venv`, install reviewed immutable
images in the local engine, provision a private CA and separate server/per-agent
TLS certificates, and create a mode-0700 state directory. The illustrative
[user unit](../../deploy/mycelial-launcher.service) runs outside agent containers.
Adjust only operator paths/host resource allowances, then validate on the actual
host. Neither that unit nor this component test is a supported-topology release
qualification. Keep the mTLS port private to provisioned agents.

The mode-0600 launcher JSON config has these exact keys:

```json
{
  "listen_host": "127.0.0.1",
  "listen_port": 9444,
  "ca_file": "/operator/launcher/ca.crt",
  "certificate": "/operator/launcher/server.crt",
  "private_key": "/operator/launcher/server.key",
  "agents": {"<client-certificate-DER-sha256>": "<agent-uuid>"},
  "catalog": "/operator/launcher/catalog.json",
  "engine_socket": "/run/user/1000/docker.sock",
  "seccomp": "/opt/mycelial/deploy/seccomp-service.json",
  "seccomp_sha256": "<sha256-of-installed-profile>",
  "state_directory": "/operator/launcher/state"
}
```

An optional `observers` key has the same form as `agents`. An observer certificate can
only ask `/v1/observe` for the state of one job of its agent, for example after a restore.
It can start, stop and close nothing. One certificate cannot be an agent and an observer.

An optional `concurrent_transfers` key (1 to 16, default 2) sets the staged artifact budget of
each agent: this number times 64 MiB. Use the same number as the agent's own artifact store.
Upgrade the launcher before the agents: an older launcher refuses each job with artifact input.

The launcher catalog has `version: 1` and 1–64 `handlers`. Each entry contains
the exact `HandlerRegistration`, `python` (an absolute executable inside the
image) and `script` (an absolute installed script inside that image). The image
must contain the locked framework and run its fixed confinement wrapper before
the script. Use `docker image inspect --format '{{.Id}}' <installed-image>` for
the immutable `imageDigest`. Image-declared volumes and unexpected environment
variables are rejected. The reference profile has no agent-selected resource,
command, mount, image, script or entrypoint override. A different profile requires
an explicit reviewed implementation; renaming a reference does not change limits.

The agent's catalog has `version: 1` and entries containing only `registration`
and `adapters`, matching the installed launcher registration. Configure its
`worker_catalog`, `work_contract_profile`, and `launcher_connection` paths. The
last points to private JSON with `origin` (HTTPS), `ca_file`, `certificate`, and
`private_key`. Provision only that agent's client key in its container. Register
and activate the exact handler through the existing owner API/SDK/CLI.

The [ticket 37 record](../../.scratch/framework-implementation/37-validation.md) lists the
attacks that a real restricted worker made, the effect of each, and the tested platform.

## Confinement and channels

Every fresh worker has a readonly image, UID/GID 65532, no capabilities,
no-new-privileges, the pinned seccomp profile, private namespaces, no network,
1 CPU, 256 MiB without swap and 64 PIDs. Input is a private readonly job mount;
scratch is a 64 MiB noexec tmpfs and output is a separate 16 MiB noexec tmpfs.
Files/core dumps/open descriptors are bounded. Readiness checks actual cgroup
files, mount flags/sizes, privilege state, network interfaces and a denied
namespace syscall. Each worker repeats the check before importing handler code.

The mTLS job channel has `/v1/stage`, `/upload`, `/launch`, `/poll`, `/reply`, `/stop` and `/ready`
operations, plus one-use `/action` admission before broker dispatch.
Certificate fingerprints select the agent; launch checks the exact
job/generation/role/handler/profile/contract. An opaque channel token stays in the
runtime. Worker-supplied IDs never select another session or broker context.
The worker retains the 1 MiB length-prefixed frame/strict sequence protocol.
The authenticated transport carries bounded job data (16 MiB including JSON
envelope); this is local job staging, not peer artifact transfer. Inputs and
action replies exceeding a frame are staged as UUID/digest references in the
readonly input mount. Aggregate staged input is bounded at 16 MiB. Output staging
is in the bounded worker tmpfs. A fixed launcher-owned non-root reader opens only
an exact UUID regular file with `O_NOFOLLOW`, bounds its bytes, and verifies its
digest. The worker waits for a `stop` receipt before exiting, keeping output
mounted until it has been copied. Normal workers use `JobChannel` unchanged.

## Received artifact input

A restricted worker reads received artifacts with the same call as a
[trusted worker](workers.md#staged-artifact-input), `JobChannel.artifact(ref)`. The agent sends
the bytes to the launcher before the launch:

1. `/v1/stage` names the exact job and, for each artifact, its two references and its size. Each
   reference must be in the job's `inputRefs`. The launcher checks the budgets and the disk.
2. `/v1/upload/<job>/<generation>/<number>` carries the bytes of one artifact, in order. The
   launcher checks the length and the SHA-256 while it writes. The agent checks the authority of
   the job and the task before each part of the file.
3. `/v1/launch` states the number of artifacts. The launcher compares the complete job with the
   staged one, then makes the staged directory the job's directory in one step.

The launcher selects each file name. No call accepts a path, a file name or a URL. The files
are in `/input/artifacts` with a manifest, in the existing read-only mount: the container gets
no other mount, no right and no network. An artifact reference in `inputRefs` without staged
bytes is only a name, and the worker cannot open it.

| Limit | Value |
| --- | --- |
| All artifacts of one job | 64 MiB and 64 files; the agent applies a smaller `maxInputBytes` first |
| All artifacts of one agent | `concurrent_transfers` times 64 MiB, until the bytes are removed |
| Uploads at the same time | `concurrent_transfers` for one agent, 32 for the launcher |
| Staged jobs without a launch | 16 for one agent, 180 seconds each |
| Free disk space | All staged artifacts, 16 MiB for each open job, and 4 MiB |

The bytes are removed when:

- a check fails: the complete staged job ends, no worker starts, and the task is `not_started`;
- the agent closes the job, or does not launch it in time;
- the worker ends in any way, after the engine reported that the container stopped;
- the launcher starts again: it removes uploads that no container used, and the artifacts of
  each stopped job.

When the engine cannot report that a container stopped, its bytes stay on the disk and in the
budget. They are removed at the first launcher start after the operator's reconciliation.

## Limits and admission

The launcher bounds stderr at 64 KiB, total output at 16 MiB, action traffic at
20/s with burst 40 and one outstanding action, and its event queue at 32.
Decision roles cannot emit actions. It admits at most 64 unresolved workers,
32 concurrent launch operations and 4096 retained job intents. Unread result
events retain admission capacity. Disk admission reserves outstanding staging
allowances plus a 4 MiB safety margin. Stop/control has
capacity outside ordinary launch admission; TLS/headers/bodies, HTTP threads,
engine calls and engine output are bounded. Saturation returns busy. The host
unit supplies an additional process/memory/CPU allowance for the launcher.

## Stopping and restart

The host supervisor enforces the original deadline without runtime polling.
Stopping uses at most five seconds of cooperative engine stop, then force-stop
and inspection. Only observed engine stopping creates `worker_instance` evidence;
engine/host failure stays unknown and retains reservations. The launcher records
an exclusive durable intent before creating a container. Duplicate job IDs are
rejected even with a new generation or after restart. It never repeats a lost
launch. Stop evidence is retained beside the intent; unfinished intents after
launcher restart block readiness until the operator stops/inspects the exact
stable containers and reconciles them. Do not delete those intents to retry work.

Input staging and job metadata remain under the private state directory; monitor
its free space and reconcile retained state through the later retention/control
workflows. The [scheduler](scheduling.md) owns fair dispatch and return capacity.
[Cancellation and expiry](cancellation.md) now use the independent watcher and
stable-job close control. Push-style `task.report` remains unavailable; use
authorised task reads. Distributed reconciliation/checkpoints (18),
decision-extension execution (20), remote artifact
transport (26), physical cleanup (29) and integrated release qualification retain
their own gates. The native-login CLI result path is shared with ticket 14; this
slice qualifies its underlying owner HTTP/SDK result interface.
