# 04: Start isolated, authenticated services

Type: task
Status: ready-for-agent
Blocked by: 02, 03
Milestone: M1
Execution: Claimed; implementation in progress.
Updated: 2026-11-06

**What to build:** An operator can start one-agent runtime instances and a separate network service, inspect safe diagnostics, and manage each service only through its authorised identity boundary.

## Acceptance criteria

- [ ] Provision private per-agent, network and IdP databases/credentials with separate migrators, parameterised access, bounded ordinary/control pools and no worker database access.
- [ ] Startup checks schema compatibility and required secret/TLS configuration; explicit operator migration succeeds while runtime DDL and cross-owner database access are denied.
- [ ] Protected management operations enforce stored principal/owner/network relationships, exact path/body bindings, command-content deduplication and expected revisions.
- [ ] Health/readiness and diagnostics expose only permitted safe state; errors, pagination and logs obey the approved bounds and reveal neither credentials nor foreign-record existence.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A17, A25, A58, A78, A80. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M1: Persistence and identity](../../framework/issues/02-persistence-and-identity.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-06: Claimed on `codex/04-isolated-authenticated-services` from `develop` at `9a2a061627a7729ffd15fd9625ed0a56754a0463` after both blockers landed. User approved HTTP/SDK/CLI, operator/PostgreSQL and Linux service-container test boundaries and this review base. Business mutations are exercised only by the scoped transaction harness until their owning tickets land; deferred routes remain unavailable.
