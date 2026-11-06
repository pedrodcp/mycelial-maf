# Mycelial — Multi-Agent Framework

A developer-focused, self-hosted framework for independent agents to discover capabilities, collaborate, and pursue goals within owner-defined policies.

The v0.1 specification is implementation-ready: Q1–Q7 design decisions are closed.
Build and verification tooling is being implemented through the
[40-ticket implementation map](.scratch/framework-implementation/map.md).
Application runtime implementation and release qualification remain pending.

- [Product specification](.scratch/framework/spec.md): complete scope, behaviour, security boundaries and acceptance criteria.
- [Implementation map](.scratch/framework/map.md): seven specified milestones and their dependency order.
- [Readiness and traceability](.scratch/framework/readiness.json): design status, with [requirement/test mapping](.scratch/framework/traceability.json).
- [Specification verification](.scratch/framework/spec-verification.md): checks actually run and their limits.
- [Domain glossary](GLOSSARY.md): project terminology.
- [Contract artifacts](docs/contracts/v1/README.md): schemas, OpenAPI, defaults, transitions and checked synthetic examples.
- [Design notes](.scratch/framework/design-notes.md): research, rationale, and proposed engineering safeguards.
- [Implementation instructions](AGENTS.md): security, readability, verification, and clarification rules.
- [Contribution workflow](CONTRIBUTING.md): branches, pull requests, and verification.
- [Repository setup](docs/repository-setup.md): repository configuration and limitations.
- [Build and verification](docs/toolchain/README.md): frozen development installation,
  project checks, dependency/native-library inventory and qualification limits.
- [Service identity compatibility](docs/toolchain/service-identity.md): real issuer
  and durable replay qualification, strict assertion provider and remaining gates.

Offline specification checks do not establish runtime security or measured capacity.
The [Q7 release gates](.scratch/framework/workload-and-release.md) define the evidence
required before a private software release.
