# Load test with 50 agents

[`load_run.py`](../../tests/integration/load_run.py) starts 50 agents of two owners on one
computer, gives them work, and compares the results with the
[limits of the release plan](../../.scratch/framework/workload-and-release.md#fifty-agent-capacity-profile).
One bad or missing measurement fails the run.

**No capacity is proved yet.** Only the small size ran, on a computer with 4 processors.

## Sizes

| `--profile` | Agents | Time for each run | Use |
| --- | --- | --- | --- |
| `small` | 6 | 30 seconds, then 3 minutes | Test the program. It proves no capacity and can fail the time limits |
| `reference` | 50 | 5 minutes, then 30 minutes | Ticket 38, with `--runs 3` |
| `soak` | 50 | 5 minutes, then 2 hours | Ticket 39 |

[`load_profile.py`](../../tools/load_profile.py) has all numbers. The `small` size permits 60
seconds for an answer and 10 seconds for a plan. The other sizes use the default limits.

## What runs

| Part | `reference` |
| --- | --- |
| Agents that do work | 10. Each work item sleeps for 250 ms |
| Agents that watch | 40. Each has one standing goal and gets events |
| Of these, agents that also ask for work | 10. Each does a plan of 8 steps, again and again |
| Events | 10 each second, and 100 more in 5 seconds, every 5 minutes |
| Work requests | 2 each second, with 16 KiB of input and almost 4 KiB of output |
| Membership questions | Each watching agent asks one every 5 seconds. After the run: 200 each second for 5 seconds |

Each owner has its own sign-in service, database cluster and certificate authority. Each agent
has its own database, database role, keys and container. Each run starts with new ones.

The installed service does not evaluate goals or plan work by itself. An application does this.
[`load_agents.py`](../../tests/integration/load_agents.py) is this application, with one process
for each watching agent. It uses the installed stores and HTTPS clients.

## Run it

Use the [rented computer](rented-host.md) or another computer with the size in the release
plan. Nothing else may run there. Prepare the images as the
[identity guide](service-identity.md#reproduce) tells. Then:

```sh
export MYCELIAL_SERVICE_IMAGE=<the service image>
export MYCELIAL_FIXTURE_PORTS=20000-20999
.venv/bin/python -m tests.integration.load_run --profile small --output "$HOME/load/small"
.venv/bin/python -m tests.integration.load_run --profile reference --runs 3 --output "$HOME/load/three"
.venv/bin/python -m tests.integration.load_run --profile soak --output "$HOME/load/soak"
```

The port range keeps the services away from the ports that Linux gives to outgoing connections.
Without it, a connection can take the port of a service before that service starts, and the
start stops with `fixture_service_start_failed`.

The output directory must be new. The command ends with 0 only when each run passed. Ctrl+C
stops it and removes all containers and databases.

### Docker without root rights

Add one setting. Then use the same commands:

```sh
export MYCELIAL_FIXTURE_ROOTLESS=1
```

This was tested with Docker 29.10, whose containers with `--network host` use the network of the
computer. Older versions, or `DOCKERD_ROOTLESS_ROOTLESSKIT_DETACH_NETNS=false`, give the containers
a network of their own, and then the test stops with `fixture_issuer_not_ready`.

## Read the results

Each `run-N` directory has:

| File | Content |
| --- | --- |
| `report.json` | Each check with its limit, the times, and all categories of errors and refusals |
| `manifest.json` | The computer, versions, image, database settings, limits and source commit |
| `tasks.json`, `reassessments.json` | The times of each work request and each event |
| `samples.jsonl` | Processors, memory, queues and the memory of each agent, every 3 seconds |
| `NN-*.jsonl`, `NN-*.log` | The records and errors of each process |

The files have random identifiers and times. They have no keys and no content. Copy the
directory to a safe place before you delete the computer.

How the times are measured:

| Check | From | To |
| --- | --- | --- |
| Event receipt | The client sends the event | The client has the receipt. A repeat after a refusal counts too |
| Acceptance | All permission checks of the requester passed, and it starts to send | The provider records its decision |
| Dispatch | The provider accepts, and a slot is free | The provider records the start of the job |
| Reassessment | The agent stores the event | The controller sees the completed evaluation |
| Membership | The client asks | The client has the answer |

`claimToDecisionSeconds` and `requestToKnownAcceptanceSeconds` have no limit in the plan. The
first starts when the requester stores its claim, thus it includes the last permission checks
before the send. The second starts when the agent decides to ask for work. `rate_limited` and `busy` are published limits, not errors: the caller
waits and asks again.

## Limits of this test

- The requester knows the correct output. It compares the digest of the result, and it does not
  download the result or start a validator. The
  [reference applications](reference-applications.md) test that part.
- The three levels of the plan have 3, 3 and 2 steps. Two steps run at a time.
- Workers are trusted processes in the container of the agent.
- The check for forbidden disclosures reads the records of the services. The attack tests have
  their own tests.
- The 200 membership questions each second after the run use the sign-in of the agents. The call
  limit then also refuses some calls of their running jobs. Such a job ends with `rate_limited`,
  outside the measured time, and the `goals` category shows `task_failed`.
- All parts share one computer, so the result says nothing about a slow network.
