# 07: Enforce live authority changes

Type: task
Status: ready-for-agent
Blocked by: 06
Milestone: M1
Execution: Claimed; implementation and qualification in progress.
Updated: 2026-11-06

**What to build:** Membership suspension, identity revocation and authority outages block affected fresh operations while preserving durable state and visible in-flight uncertainty.

## Acceptance criteria

- [ ] Each protected cross-agent exchange verifies both applicable memberships online with fresh, exactly bound responses; no cached approval substitutes during network-service loss.
- [ ] Process authenticated membership events and periodic reconciliation without allowing stale/reordered events to reinstate authority; connected work observes revision changes within the specified bound.
- [ ] Known suspension/compromise blocks affected queued and fresh dispatch, preserves records and notifies authorised owners; reinstatement does not revive expired grants or terminal/suspended work.
- [ ] Exercise issuer/client/proof-key rotation, bounded unknown-key refresh, clock trust failure and authority outages; document the unavoidable in-flight cross-host race without asserting confirmed stopping.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A12, A13, A61, A63. This ticket contributes its stated slice of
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

- 2026-11-06: Claimed on `codex/07-live-authority-changes` from merged ticket 06 (`252dc3e`). Authorized TDD seams: public HTTP/SDK/CLI and explicit PostgreSQL/Keycloak compatibility harness. Later peer business and worker gates stay closed.

- 2026-11-06: User explicitly approved a 4 MiB administrative safety payload reserve
  within the existing 256 MiB total, reducing ordinary payload admission to 252 MiB.
  Raw event/result content remains in payload storage and accounting. The existing
  independent control reserve and all overall ceilings remain unchanged.
