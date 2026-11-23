# Mycelial — Multi-Agent Framework

A developer-focused, self-hosted Python framework for networks of independently
owned agents. Agents discover each other's capabilities, agree on work, plan
toward structured goals, delegate and react to events — always within the
policies, budgets and approvals set by each agent's owner.

Developers define capabilities, goal types, planning methods and owner policies,
launch an agent, join an approved network and collaborate with separately owned
agents without rebuilding the coordination, policy, planning and persistence
machinery. Behaviour can be programmed, language-model driven, or a hybrid;
language models are optional. Dataset profiling is a reference application, not
the framework's domain model.

> **Status: pre-release (`0.1.0.dev0`).** Not released and not qualified for
> production use. See [Project status](#project-status).

## Contents

- [What the framework provides](#what-the-framework-provides)
- [Project status](#project-status)
- [Getting started](#getting-started)
- [Repository layout](#repository-layout)
- [Documentation](#documentation)
- [Contributing and security](#contributing-and-security)
- [Background](#background)

## What the framework provides

| Part | Responsibility |
| --- | --- |
| Python SDK | Define capabilities, goal types, planning methods, owner policies, validators and programmatic management. |
| Agent runtime | Host one agent; expose its API; coordinate goals, plans and tasks; enforce policies; persist state and knowledge. |
| Network service | Maintain approved membership and the capability directory under one network administrator. |
| Management API and CLI | Authenticated, role-scoped control of membership, goals, tasks, approvals and diagnostics. |
| Reference deployment | Local Python processes and Linux containers, using PostgreSQL and Keycloak. |

Each runtime instance hosts exactly one agent. Owners control their own runtime
and storage; the network service only holds membership and directory records.
Agents talk over language-neutral HTTPS contracts and are identified by a stable
agent ID independent of their endpoint URL.

Core vocabulary — owner, network administrator, capability, goal, plan, task,
work request, approval, work budget and more — is defined in the
[glossary](GLOSSARY.md).

## Project status

Updated 2026-11-17. The authoritative, per-ticket record is the
[implementation map](.scratch/framework-implementation/map.md).

- **Specification:** the [v0.1 specification](.scratch/framework/spec.md) is
  implementation-ready. Open design decisions Q1–Q7 were closed on 2026-11-05.
- **Implementation:** work proceeds through 40 dependency-ordered tickets grouped
  into seven milestones (M0–M6). Tickets **01–30 are integrated** on `develop`.
- **Release qualification:** not started. The
  [Q7 release gates](.scratch/framework/workload-and-release.md) define the
  evidence required before a private preview.

| Milestone | Scope | Tickets | State |
| --- | --- | --- | --- |
| M0 | Locked toolchain, service identity, human login | 01–03 | Integrated |
| M1 | Isolated services, membership and directory, durable delivery, live authority | 04–07 | Integrated |
| M2 | Owner policies, protected broker, single-use approvals, goal budgets, disclosure, asynchronous work | 08–13 | Integrated |
| M3 | Trusted-process and restricted Linux workers, scheduling, cancellation, recovery, delegation, decision extensions | 14–20 | Integrated |
| M4 | Structured planning, event reassessment, goal outcomes, standing goals | 21–24 | Integrated |
| M5 | Observations, artifacts, validation, performance selection, retention, backups, restore | 25–31 | 25–30 integrated; 31 (quarantined restore) in progress |
| M6 | Upgrades, reference applications, topology/security/concurrency/isolation qualification, 50-agent measurements, soak, preview evidence | 32–40 | Not started |

Passing a ticket does not complete its parent milestone or any release gate.
Functionality owned by an unfinished ticket stays unavailable and fails closed.

## Getting started

### Requirements

| Component | Pinned version |
| --- | --- |
| CPython (standard GIL build) | 3.14.7 |
| uv | 0.13.7, bootstrapped from hash-pinned PyPI artifacts |
| PostgreSQL | 17 (reference images: 17.11) |
| Keycloak | 26.8.1, with the strict assertion provider in [`integrations/keycloak`](integrations/keycloak) |

Container base images are pinned by digest in
[images.lock.json](docs/toolchain/images.lock.json). Restricted workers and the
reference deployment target Linux; development checks also run on macOS.

### Install and verify

From a POSIX shell at the repository root:

```sh
python3.14 -m venv .runtime/bootstrap
.runtime/bootstrap/bin/python -m pip install --index-url https://pypi.org/simple --require-hashes -r tools/bootstrap-requirements.txt
.runtime/bootstrap/bin/uv sync --frozen --all-groups --no-install-project --no-build
.runtime/bootstrap/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation
.venv/bin/python tools/check.py
.venv/bin/mycelial --version
```

`tools/check.py` runs the offline checks: lock verification, Ruff formatting and
linting, strict mypy, import-boundary checks, contract verification and pytest.
Tests that need real Linux, PostgreSQL or Keycloak are opt-in and skipped by
default. The [toolchain guide](docs/toolchain/README.md) explains each step,
individual commands, dependency audits, the SBOM and qualification limits. After
editing source, reinstall with `--reinstall-package mycelial-maf` before
re-running checks.

### CLI

The installed `mycelial` command is the single entry point. Run
`mycelial --help` for the current list. Command groups include:

| Group | Purpose |
| --- | --- |
| `auth` | Human sign-in, refresh and sign-out through the configured identity provider |
| `serve`, `database migrate` | Run one configured TLS service; apply migrations explicitly (never automatic) |
| `diagnostics` | Inspect an authorised agent's safe state |
| `network`, `membership` | Enrollment, membership and capability directory |
| `goal`, `task`, `approval` | Goals, work and single-use owner approvals |
| `knowledge`, `validation`, `performance` | Observations, requester validation and collaborator selection evidence |
| `retention`, `backup` | Retention cleanup and authenticated control backups |

Service configuration is strict TOML (version 1) with no inline secrets. See the
[service foundation guide](docs/toolchain/services.md) for a complete synthetic
example.

## Repository layout

| Path | Contents |
| --- | --- |
| [`src/mycelial`](src/mycelial) | SDK, CLI, launcher, workers, policy, planning and scheduling core |
| [`src/mycelial/services`](src/mycelial/services) | Agent and network services, HTTP clients, CLI commands and [database migrations](src/mycelial/services/migrations) |
| [`src/mycelial/identity`](src/mycelial/identity) | OAuth/DPoP verification, human login, key and replay storage |
| [`tests`](tests) | Unit tests; [`tests/integration`](tests/integration) holds opt-in real-service tests |
| [`tools`](tools) | Check runner, bootstrap requirements, fixtures and image builders |
| [`deploy`](deploy) | Service Dockerfile, seccomp profile and systemd units for the launcher and backups |
| [`integrations/keycloak`](integrations/keycloak) | Keycloak strict assertion provider |
| [`docs/contracts/v1`](docs/contracts/v1/README.md) | Protocol schema, OpenAPI, transitions, synthetic examples and verifiers |
| [`docs/toolchain`](docs/toolchain/README.md) | Build, operator and feature guides |
| [`docs/adr`](docs/adr) | Architecture decision records |
| [`.scratch/framework`](.scratch/framework/spec.md) | Specification, Q1–Q7 designs, release gates, traceability |
| [`.scratch/framework-implementation`](.scratch/framework-implementation/map.md) | Ticket map, tickets, PR records, reviews and qualification evidence |

## Documentation

### Specification and design

- [Product specification](.scratch/framework/spec.md): scope, behaviour, security
  boundaries and acceptance criteria.
- Approved designs: [Q1 contracts and states](.scratch/framework/contracts-and-states-proposal.md),
  [Q2 execution and recovery](.scratch/framework/execution-and-recovery-proposal.md),
  [Q3 identity and membership](.scratch/framework/identity-and-membership-proposal.md),
  [Q4 policies and limits](.scratch/framework/policy-and-limits-proposal.md),
  [Q5 knowledge and retention](.scratch/framework/knowledge-and-retention-proposal.md),
  [Q6 implementation and operations](.scratch/framework/implementation-and-operations.md),
  [Q7 workload and release gates](.scratch/framework/workload-and-release.md).
- [Milestone map](.scratch/framework/map.md) and
  [40-ticket implementation map](.scratch/framework-implementation/map.md).
- [Readiness](.scratch/framework/readiness.json),
  [traceability](.scratch/framework/traceability.json) and
  [specification verification](.scratch/framework/spec-verification.md).
- [Design notes](.scratch/framework/design-notes.md) and
  [runtime research](.scratch/framework/runtime-research.md).
- [Glossary](GLOSSARY.md) and [architecture decisions](docs/adr).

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

### Operator and feature guides

| Area | Guides |
| --- | --- |
| Build and identity | [Toolchain](docs/toolchain/README.md), [service identity](docs/toolchain/service-identity.md), [human login](docs/toolchain/human-login.md) |
| Services and network | [Service foundation](docs/toolchain/services.md), [directory](docs/toolchain/directory.md), [delivery](docs/toolchain/delivery.md), [live authority](docs/toolchain/live-authority.md) |
| Policy and authority | [Policies](docs/toolchain/policies.md), [broker](docs/toolchain/broker.md), [approvals](docs/toolchain/approvals.md), [goal budgets](docs/toolchain/goals.md), [disclosures](docs/toolchain/disclosures.md) |
| Execution | [Asynchronous work](docs/toolchain/asynchronous-work.md), [workers](docs/toolchain/workers.md), [restricted workers](docs/toolchain/restricted-workers.md), [scheduling](docs/toolchain/scheduling.md), [cancellation](docs/toolchain/cancellation.md), [recovery](docs/toolchain/recovery.md), [delegation](docs/toolchain/delegation.md) |
| Goals and knowledge | [Planning](docs/toolchain/planning.md), [knowledge](docs/toolchain/knowledge.md), [artifacts](docs/toolchain/artifacts.md), [validation](docs/toolchain/validation.md), [performance](docs/toolchain/performance.md), [reference applications](docs/toolchain/reference-applications.md) |
| Data lifecycle | [Retention](docs/toolchain/retention.md), [backups](docs/toolchain/backups.md) |

## Contributing and security

- [Contribution workflow](CONTRIBUTING.md): `<agent>/<topic>` branches from
  `develop`, pull requests into `develop`, merge-commit releases into `main`.
- [Implementation instructions](AGENTS.md): security, readability, verification
  and clarification rules.
- [Repository setup](docs/repository-setup.md) and the
  [local issue tracker](docs/agents/issue-tracker.md).

Treat every external input as untrusted, keep secrets out of source control,
command arguments and logs, and use only synthetic data in examples and tests.
Offline checks do not establish deployed security or measured capacity; those
are covered by the M6 qualification tickets.

No licence file has been added yet.

## Background

The concept builds on *Multi-agent Systems Approach to Industry 4.0: Enabling
Collaboration Considering a Blockchain for Knowledge Representation* and the
author's 2020 MEI dissertation. These are conceptual starting points held outside
this repository; blockchain is not a requirement of the framework.
