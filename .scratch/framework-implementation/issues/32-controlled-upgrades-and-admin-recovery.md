# 32: Upgrade capabilities and recover administration safely

Type: task
Status: ready-for-agent
Blocked by: 28, 31
Milestone: M6
Execution: Not started.
Updated: 2026-11-05

**What to build:** An operator can replace installed implementations or recover sole-administrator access without silently changing accepted work or resurrecting authority.

## Acceptance criteria

- [ ] Drain affected capability/method/validator/checkpoint bindings, withdraw directory availability and decline unavailable exact contracts until original work settles or cancellation is confirmed.
- [ ] Use dependency manifests to drain the full shared-image/library/handler blast radius; preserve accepted contracts and let security revocation take precedence.
- [ ] Run explicit locked expand/backfill/contract migrations with permitted backups, compatibility/invariant probes and resumable backfills; reject blind schema downgrade or old-action replay.
- [ ] Exercise compatible image rollback/forward repair and failure during drain/migration without resetting usage, uncertainty or retained contract identities.
- [ ] Document and demonstrate offline protected sole-admin recovery: fence changes, authenticate the operator/replacement MFA principal, advance authority revision, revoke old authority and audit restoration of exactly one administrator.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A05, A39, A40, A61, A82. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M6: API/CLI examples and qualification](../../framework/issues/07-qualification-and-private-preview.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
