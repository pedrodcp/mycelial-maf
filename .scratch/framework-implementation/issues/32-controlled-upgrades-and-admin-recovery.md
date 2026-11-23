# 32: Upgrade capabilities and recover administration safely

Type: task
Status: done
Blocked by: 28, 31
Milestone: M6
PR: [#34](https://github.com/pedrodcp/mycelial-maf/pull/34)
Updated: 2026-11-23

**What to build:** An operator can replace installed implementations or recover sole-administrator access without silently changing accepted work or resurrecting authority.

## Acceptance criteria

- [x] Drain affected capability/method/validator/checkpoint bindings, withdraw directory availability and decline unavailable exact contracts until original work settles or cancellation is confirmed.
- [x] Use dependency manifests to drain the full shared-image/library/handler blast radius; preserve accepted contracts and let security revocation take precedence.
- [ ] (Deferred to [51](51-locked-schema-migrations.md)) Run explicit locked expand/backfill/contract migrations with permitted backups, compatibility/invariant probes and resumable backfills; reject blind schema downgrade or old-action replay.
- [ ] (Deferred to [52](52-image-rollback-and-forward-repair.md)) Exercise compatible image rollback/forward repair and failure during drain/migration without resetting usage, uncertainty or retained contract identities.
- [ ] (Deferred to [53](53-sole-admin-recovery.md)) Document and demonstrate offline protected sole-admin recovery: fence changes, authenticate the operator/replacement MFA principal, advance authority revision, revoke old authority and audit restoration of exactly one administrator.
- [ ] (Upgrade slice verified. Deferred to [51](51-locked-schema-migrations.md), [52](52-image-rollback-and-forward-repair.md) and [53](53-sole-admin-recovery.md) for their boundaries) Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] (Upgrade slice) Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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
- 2026-11-17: User narrowed this ticket to the upgrade slice (criteria 1–2) and chose local Docker plus native validation. Criteria 3, 4 and 5 moved to [51](51-locked-schema-migrations.md), [52](52-image-rollback-and-forward-repair.md) and [53](53-sole-admin-recovery.md).

## Answer

Operator-driven controlled upgrades: `mycelial upgrade plan|status|activate`
([guide](../../../docs/toolchain/upgrades.md)), implemented in
`src/mycelial/services/upgrades.py` and `upgrade_cli.py`.

- **Plan:** a complete dependency manifest (exactly the installed handlers;
  typed `image:`/`library:`/`handler:`/`runtime:` identifiers, with implicit
  handler and image identities) gives the blast radius. Affected capability
  contracts move to `draining`. The directory capability set omits drained and
  suspended contracts, and a runtime-wide change drains the whole agent. An
  incomplete manifest or unknown dependency fails closed.
- **Admission:** the existing exact selector declines new requests for drained
  contracts with `contract_unavailable`, while accepted pins continue. Suspension
  applies to accepted work immediately.
- **Settlement:** one read-only snapshot counts six families: pending requests,
  open tasks, active worker sessions, unconsumed checkpoints, pinned validations
  and running decision jobs. Storage faults are never reported as settled.
- **Activation:** bound to the exact drained profile and refused until settled.
  A drained contract is re-enabled unchanged, or replaced by exactly one new
  version, which inherits availability and suspension. Reusing an accepted
  name/version is refused (`contract_version_reused`), and every available
  contract needs an installed handler.

### Acceptance mapping (partial slices only)

| ID | Evidence | Remaining |
| --- | --- | --- |
| A05 | `test_drained_profile_declines_new_exact_requests_but_keeps_accepted_pins`, `test_security_suspension_takes_precedence_over_upgrade_planning`, `test_activation_keeps_security_suspension` | live service end-to-end, 35 |
| A39 | settlement/activation unit tests; `test_settlement_counts_every_family_bound_to_the_drained_exact_bindings`, `test_operator_cli_reports_settlement_and_activates_only_when_settled` (Postgres) | public peer-flow drill with real workers, restart/race qualification (36) |
| A40 | admission seam test; `test_activation_installs_new_version_but_never_reuses_an_accepted_version`; `test_accepted_versions_pin_first_digest` | rediscovery through the live directory |
| A82 | blast-radius tests (library, image, runtime, fail-closed manifest) | migrations (51), rollback drills (52), admin recovery (53) |

No whole acceptance ID or later gate is declared passed. Known boundaries are
listed in the guide: decision handlers are gated rather than refused, and
restart and republish remain manual operator steps.
