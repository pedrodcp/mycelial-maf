# Mycelial — Multi-Agent Framework

**Mycelial lets software agents that belong to different owners work together,
while each owner keeps control of their own agent.**

It is a self-hosted Python framework. Your agent can find another owner's agent,
ask it to do work, and check the result. Before your agent accepts work, shares
data or takes a protected action, it checks the rules, budgets and approvals that
you set.

> [!WARNING]
> **Pre-release (`0.1.0.dev0`).** There is no release yet, and Mycelial is not
> ready for production use. Interfaces can change without notice. See
> [Project status](#project-status).

## Contents

- [Why Mycelial](#why-mycelial)
- [How it works](#how-it-works)
- [Quick start](#quick-start)
- [Project status](#project-status)
- [Command line](#command-line)
- [Repository layout](#repository-layout)
- [Documentation](#documentation)
- [Contributing](#contributing)
- [Background](#background)
- [Licence](#licence)

## Why Mycelial

Connecting two agents is easy. It is harder when they belong to different people,
because neither side should have to trust the other's code, data or promises.
Mycelial provides the parts you would otherwise build yourself:

- **Owner policies.** Rules in a TOML file allow an operation, deny it, or stop it
  until the owner approves. An operation that no rule matches is denied.
- **Single-use approvals.** An approval covers one exact operation, once.
- **Work budgets.** A goal has a fixed allowance of work requests, shared with any
  work it delegates.
- **Goals and plans.** Agents work toward structured goals with planning methods
  that the owner approved, and reassess them when events arrive.
- **Checked results.** The requester runs its own checks. "The other agent says it
  finished" does not count as success.
- **Durable state.** Work, messages and budgets are stored in PostgreSQL. After a
  failure, an uncertain result stays marked as uncertain and is not guessed.

Agent behaviour can be ordinary code, driven by a language model, or both.
Language models are optional, and no model provider is built in.

## How it works

```mermaid
flowchart LR
    A["Owner A<br/>agent runtime"] <-->|"work, events and results<br/>over HTTPS"| B["Owner B<br/>agent runtime"]
    A <-->|"membership and discovery"| N["Network service"]
    B <-->|"membership and discovery"| N
    A --- PA[("Owner A<br/>PostgreSQL")]
    B --- PB[("Owner B<br/>PostgreSQL")]
    N --- PN[("Network<br/>PostgreSQL")]
```

1. A network administrator approves each agent that joins the network.
2. Each agent publishes its **capabilities**: exact contracts for the work it can do.
3. An agent finds a capability in the directory, then contacts its provider directly.
4. The provider's policy decides whether to accept the work.
5. The provider runs the work in a separate worker and returns the result.
6. The requester checks the result before it counts toward a goal.

The network service holds only membership and directory records. Each owner runs
their own agent and database. Keycloak issues the identities that services and
people use to sign in.

| Part | What it does |
| --- | --- |
| Python SDK | Defines capabilities, goal types, planning methods, policies and validators |
| Agent runtime | Hosts one agent, enforces its policies and stores its state |
| Network service | Keeps the approved members and the capability directory |
| Management API and CLI | Lets owners and administrators control and inspect the system |
| Reference deployment | Runs as local Python processes or Linux containers |

The [glossary](GLOSSARY.md) defines the project's terms.

## Quick start

This installs Mycelial from source and runs two local examples. They need no
database, identity provider or network service.

You need Git, a POSIX shell on Linux or macOS, and **CPython 3.14.11** (the standard
build) available as `python3.14`. If `python3.14 --version` does not show 3.14.11, run
these steps first. They need only an older `python3`:

```sh
cd "$HOME"
python3 -m venv "$HOME/.uv-tool"
"$HOME/.uv-tool/bin/python" -m pip install --upgrade pip uv
"$HOME/.uv-tool/bin/uv" python install 3.14.11
export PATH="$HOME/.local/bin:$PATH"
python3.14 --version
```

The last line must show `Python 3.14.11`. The [toolchain guide](docs/toolchain/README.md#install-python)
explains the steps.

### 1. Install

```sh
git clone https://github.com/pedrodcp/mycelial-maf.git
cd mycelial-maf
python3.14 -m venv .runtime/bootstrap
.runtime/bootstrap/bin/python -m pip install --index-url https://pypi.org/simple --require-hashes -r tools/bootstrap-requirements.txt
.runtime/bootstrap/bin/uv sync --frozen --all-groups --no-install-project --no-build
.runtime/bootstrap/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation
.venv/bin/mycelial --version
```

The first sync installs the locked dependencies. The second installs Mycelial.

### 2. Ask a policy for a decision

Save this as `policy_demo.py` in the repository root. It loads the
[example policy](docs/contracts/v1/policy-example.toml) and asks whether the agent
may share three kinds of data:

```python
from pathlib import Path

from mycelial.policy import evaluate_policy, parse_policy_toml

policy = parse_policy_toml(Path("docs/contracts/v1/policy-example.toml").read_bytes())
for label in ("internal", "restricted", "unlabelled"):
    decision = evaluate_policy(policy, "share.input", {"/data/classification": label})
    print(f"{label}: {decision.effect}")
```

Run it with `.venv/bin/python policy_demo.py`:

```text
internal: require_approval
restricted: deny
unlabelled: deny
```

No rule mentions `unlabelled`, so the policy denies it.

### 3. Run the planning example

```sh
.venv/bin/python -m examples.reference_apps.probes
```

This prints JSON for a simulated incident plan: gather facts, mitigate, then
verify. The plan makes `mitigate` ready only after `gather` has passed its check,
and the policy still requires the owner's approval for it.

### Go further

- **Run agents that work together.** This needs Linux, containers, PostgreSQL 17
  and Keycloak 26.8.4. The
  [reference applications guide](docs/toolchain/reference-applications.md#running-the-cross-owner-example)
  runs one requester and two providers in a test setup.
- **Configure a service.** The [service guide](docs/toolchain/services.md) has a
  complete example configuration.
- **Check your changes.** Run `.venv/bin/python tools/check.py`. The
  [toolchain guide](docs/toolchain/README.md) explains each check.

## Project status

The core framework is built, but its release tests have not started. At the end of
December 2026, 46 of 63 planned tickets were done.

| Area | State |
| --- | --- |
| Identity, membership, discovery and message delivery | Built |
| Policies, approvals, budgets and data sharing | Built |
| Workers, scheduling, cancellation and delegation | Built; restricted Linux workers cannot take artifact input yet |
| Goals, planning, events and result checks | Built |
| Backup and restore | Partial; restored records stay in quarantine and cannot start new work |
| Database schema upgrades and image rollback | Not finished |
| Security, outage, load and two-hour endurance qualification | Not started |

"Built" means that the ticket's own tests passed. It does not mean that the area is
qualified for release. Unfinished functions stay unavailable. The
[implementation map](.scratch/framework-implementation/map.md) has the current state
of every ticket, and the [release gates](.scratch/framework/workload-and-release.md)
list the evidence a first preview needs.

## Command line

`mycelial` is the single command for people who run or own agents. These groups are
the main ones; `mycelial --help` lists them all.

| Group | Purpose |
| --- | --- |
| `auth` | Sign in, refresh and sign out |
| `serve`, `database plan`, `database migrate` | Run one service; show and run the locked database migration, which never runs automatically |
| `network`, `membership`, `capability` | Join a network, manage members, publish and find capabilities |
| `definition`, `approval` | Activate owner definitions such as policies; review and grant approvals |
| `goal`, `task`, `validation` | Submit and follow goals, tasks and result checks |
| `knowledge`, `performance`, `diagnostics` | Inspect observations, collaborator history and agent state |
| `retention`, `backup`, `upgrade` | Clean up old data, back up control records and upgrade capabilities |

## Repository layout

| Path | Contents |
| --- | --- |
| [`src/mycelial`](src/mycelial) | SDK, CLI, launcher, workers, policy, planning and scheduling core |
| [`src/mycelial/services`](src/mycelial/services) | Agent and network services, HTTP clients, CLI commands and [database migrations](src/mycelial/services/migrations) |
| [`src/mycelial/identity`](src/mycelial/identity) | OAuth/DPoP verification, human login, key and replay storage |
| [`tests`](tests) | Unit tests; [`tests/integration`](tests/integration) holds opt-in real-service tests |
| [`tools`](tools) | Check runner, bootstrap requirements, fixtures and image builders |
| [`examples/reference_apps`](examples/reference_apps) | Two reference applications, kept outside the framework core |
| [`deploy`](deploy) | Service Dockerfile, seccomp profile and systemd units for the launcher and backups |
| [`integrations/keycloak`](integrations/keycloak) | Keycloak strict assertion provider |
| [`docs/contracts/v1`](docs/contracts/v1/README.md) | Protocol schema, OpenAPI, transitions, synthetic examples and verifiers |
| [`docs/toolchain`](docs/toolchain/README.md) | Build, operator and feature guides |
| [`docs/adr`](docs/adr) | Architecture decision records |
| [`.scratch/framework`](.scratch/framework/spec.md) | Specification, Q1–Q7 designs, release gates, traceability |
| [`.scratch/framework-implementation`](.scratch/framework-implementation/map.md) | Ticket map, tickets, PR records, reviews and qualification evidence |

## Documentation

New here? Read the [glossary](GLOSSARY.md), then the
[specification](.scratch/framework/spec.md), then the guide for the part you need.

### Operator and feature guides

| Area | Guides |
| --- | --- |
| Build and identity | [Toolchain](docs/toolchain/README.md), [service identity](docs/toolchain/service-identity.md), [human login](docs/toolchain/human-login.md) |
| Services and network | [Service foundation](docs/toolchain/services.md), [directory](docs/toolchain/directory.md), [delivery](docs/toolchain/delivery.md), [live authority](docs/toolchain/live-authority.md) |
| Policy and authority | [Policies](docs/toolchain/policies.md), [broker](docs/toolchain/broker.md), [approvals](docs/toolchain/approvals.md), [goal budgets](docs/toolchain/goals.md), [disclosures](docs/toolchain/disclosures.md) |
| Execution | [Asynchronous work](docs/toolchain/asynchronous-work.md), [workers](docs/toolchain/workers.md), [restricted workers](docs/toolchain/restricted-workers.md), [scheduling](docs/toolchain/scheduling.md), [cancellation](docs/toolchain/cancellation.md), [recovery](docs/toolchain/recovery.md), [delegation](docs/toolchain/delegation.md) |
| Goals and knowledge | [Planning](docs/toolchain/planning.md), [knowledge](docs/toolchain/knowledge.md), [artifacts](docs/toolchain/artifacts.md), [validation](docs/toolchain/validation.md), [performance](docs/toolchain/performance.md), [reference applications](docs/toolchain/reference-applications.md) |
| Operations | [Retention](docs/toolchain/retention.md), [backups](docs/toolchain/backups.md), [restore into quarantine](docs/recovery.md), [capability upgrades](docs/toolchain/upgrades.md), [schema migrations](docs/toolchain/migrations.md), [administrator recovery](docs/toolchain/administrator-recovery.md) |

### Contracts (protocol v1)

The [contracts README](docs/contracts/v1/README.md) indexes the JSON Schema bundle,
[OpenAPI](docs/contracts/v1/openapi.json), [state transitions](docs/contracts/v1/state-transitions.md)
and the profiles for [structured planning](docs/contracts/v1/structured-planning.md),
[decision extensions](docs/contracts/v1/decision-extensions.md),
[event reassessment](docs/contracts/v1/event-reassessment.md),
[goal outcomes](docs/contracts/v1/goal-outcomes.md),
[standing goals](docs/contracts/v1/standing-goals.md),
[identity](docs/contracts/v1/identity-and-membership.md),
[policy](docs/contracts/v1/policy-and-limits.md),
[execution](docs/contracts/v1/execution-and-recovery.md) and
[knowledge](docs/contracts/v1/knowledge-and-retention.md).

### Design records

- [Specification](.scratch/framework/spec.md): scope, behaviour, security boundaries
  and acceptance criteria.
- Approved designs: [contracts and states](.scratch/framework/contracts-and-states-proposal.md),
  [execution and recovery](.scratch/framework/execution-and-recovery-proposal.md),
  [identity and membership](.scratch/framework/identity-and-membership-proposal.md),
  [policies and limits](.scratch/framework/policy-and-limits-proposal.md),
  [knowledge and retention](.scratch/framework/knowledge-and-retention-proposal.md),
  [implementation and operations](.scratch/framework/implementation-and-operations.md),
  [workload and release gates](.scratch/framework/workload-and-release.md).
- [Architecture decisions](docs/adr), [design notes](.scratch/framework/design-notes.md)
  and [requirement traceability](.scratch/framework/traceability.json).

## Contributing

Read the [contribution guide](CONTRIBUTING.md) first. Branch from `develop` and open
pull requests against `develop`. Work is tracked in
[Markdown files in this repository](docs/agents/issue-tracker.md), not in GitHub
Issues.

Use only synthetic data in examples and tests, and keep secrets out of commits,
command arguments and logs.

To report a security problem, follow the [security page](SECURITY.md). Do not post it
in public.

## Background

The concept builds on *Multi-agent Systems Approach to Industry 4.0: Enabling
Collaboration Considering a Blockchain for Knowledge Representation* and the
author's 2020 MEI dissertation. These are conceptual starting points held outside
this repository; blockchain is not a requirement of the framework.

## Licence

Mycelial is available under the Apache License 2.0. The full text is in the
`LICENSE` file at the repository root.
