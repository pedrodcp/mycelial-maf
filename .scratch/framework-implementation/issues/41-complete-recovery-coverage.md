# 41: Complete recovery evidence coverage and resume proven-safe restored work

Type: task
Status: ready-for-agent
Blocked by: 31
Milestone: M6
Execution: Not started. Split from ticket 31 by user decision on 2026-11-19.
Updated: 2026-11-19

**What to build:** A restored authority leaves whole-authority quarantine only for
operations whose complete current evidence, live authority and external effects are
reconciled, instead of every restore staying quarantined.

## Acceptance criteria

- [ ] Capture every owning mutation boundary listed as missing in
  [31-source-coverage.md](../31-source-coverage.md) for the `deletion`, `revocation`,
  `fencing`, `accounting`, `action`, `child`, `session` and `delivery` scopes, each
  with a typed independent intent before the mutation, atomic owning SQL plus relay,
  terminal publication before acknowledgement, and qualified fresh-use guards. Mark a
  scope covered only after all of its write and fresh-use paths are qualified.
- [ ] Implement the design's fenced capture epoch, streamed safe baseline, epoch
  rollover linkage and definite-abort protocols, so checkpoints can truthfully
  advertise `coverageScopes`, `baselineHash` and `stateRoot`.
- [ ] Replay the latest covered state over restored control and quarantine exactly the
  dependency closure of any missing usage/action/child ledger or deletion history,
  relaxing whole-authority quarantine only through an explicit validated closure.
- [ ] Requery live identity/membership and original-owner authority, reconcile
  supervisor, allocations, child tasks and external effects, and enable at least one
  operation proven safe; unknown effects keep reservations, claims and tombstones.
- [ ] Verify through public API/SDK/CLI surfaces, including denial, race, fault and
  restart cases for the boundaries introduced, plus the refreshed disk-loss drill.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks;
  record exact commands/configuration/results and map tests to acceptance IDs.

## Verification scope

Acceptance IDs: A55, A77, A82. Release qualification in ticket 36 depends on this
ticket. Ticket 31's whole-authority quarantine result remains the required behaviour
until each relaxation here is qualified.

## Design basis

- [31 design](../31-design.md), slices 3–6, and the
  [source coverage inventory](../31-source-coverage.md).
- [Implementation and operations](../../framework/implementation-and-operations.md),
  restore procedure.

## Comments

- 2026-11-19: Created when the user approved splitting ticket 31. Ticket 31 closes on
  the design's V1 rule: a restore keeps the whole authority quarantined while any
  required scope is incomplete, so no fresh work is enabled from a restore. The
  capture slices already on ticket 31's branch carry over as this ticket's starting
  point.
