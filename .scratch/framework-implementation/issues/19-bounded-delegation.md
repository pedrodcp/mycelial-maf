# 19: Delegate accepted work under inherited constraints

Type: task
Status: ready-for-agent
Blocked by: 17
Milestone: M3
Execution: Claimed on `codex/19-bounded-delegation`.
Updated: 2026-11-09

**What to build:** A provider can fulfil an accepted task through another eligible participant while original owners retain control of disclosure and root work limits.

## Acceptance criteria

- [ ] Create child requests only after obtaining exact root allocations and current online membership/disclosure permissions; each recipient also applies its own policies.
- [ ] Inherit and tighten parent deadlines, delegation depth, shared allowances and outstanding-task reservations; reject cycles and any attempted independent fresh budget.
- [ ] Track child acceptance separately from root allocation claims, preserve unknown delivery/execution and expose child progress through permitted relationships only.
- [ ] Propagate cancellation/expiry/security restrictions through recorded descendants, distinguishing requested, finished and confirmed or uncertain stopping.
- [ ] Verify concurrent descendants cannot spend one final unit or release possibly active shared capacity merely because a peer is unreachable.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A09, A29, A48, A54, A56, A57, A73. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M3: Isolated execution](../../framework/issues/04-isolated-execution.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-09: Claimed from `develop` at `8d80fb9` after GitHub confirmed PR #19 merged. User authorises recommended boundaries and stopping at PR creation. Test seams: installed authenticated delegation requester, online root/provider API and owner SDK/CLI progress; real PostgreSQL/TLS race, fault, restart and stop propagation compatibility. No hosted Actions.
