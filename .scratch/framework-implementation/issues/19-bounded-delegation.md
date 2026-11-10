# 19: Delegate accepted work under inherited constraints

Type: task
Status: ready-for-agent
Blocked by: 17
Milestone: M3
Execution: Implemented and independently reviewed on `codex/19-bounded-delegation`; local component verification recorded below. Stop at feature PR creation.
Updated: 2026-11-10

**What to build:** A provider can fulfil an accepted task through another eligible participant while original owners retain control of disclosure and root work limits.

## Acceptance criteria

- [x] Create child requests only after obtaining exact root allocations and current online membership/disclosure permissions; each recipient also applies its own policies.
- [x] Inherit and tighten parent deadlines, delegation depth, shared allowances and outstanding-task reservations; reject cycles and any attempted independent fresh budget.
- [x] Track child acceptance separately from root allocation claims, preserve unknown delivery/execution and expose child progress through permitted relationships only.
- [x] Propagate cancellation/expiry/security restrictions through recorded descendants, distinguishing requested, finished and confirmed or uncertain stopping.
- [x] Verify concurrent descendants cannot spend one final unit or release possibly active shared capacity merely because a peer is unreachable.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

## Answer

Implemented accepted-task delegation at the approved installed requester boundary.
`WorkSearchScope.parent_task_id` binds an actual accepted parent; the original root
queries current accepted ancestors at configured endpoints, charges every attempt
under its original budget and returns fixed inherited limits. Descendants cannot
extend completion bounds, reset limits, exceed the receiving owner's depth limit
or revisit an accepted provider. Authenticated exact relationship checks precede
parent network I/O; token/HTTP authority checks share a five-second deadline.

Installed owner derivation preserves initial and later-input origins. Every original
authority must permit the exact recipient/action/content/purpose, and the receiver
still applies its own policy. Bounded parallel authority checks and the post-schema
refresh retain the same claims and expiry. Generic planner and worker delegation
adapters remain gated.

Durable child tracking separates acceptance, stopping and external effects;
owner API/SDK/CLI progress uses bounded caller-bound pagination. Recorded child
attempts receive durable withdrawal/cancellation under known owner/security/expiry
restrictions. Withdrawal fences delayed originals and preserves accepted tasks.
Unknown children retain original shared places across service outage/restart;
root-owned reconciliation releases only independently settled places, without
refunding spent units. Delegated retries get fresh requests/units and retain the
original completion bound and cumulative counters.

Runtime `0d97739` and final test/guide follow-up `9d66940` have no remaining
[Standards or Spec findings](../reviews/19-code-review.md). Migration
`0014_delegation` and explicit runtime grants (including bounded withdrawal quota
accounting) must precede the matching runtime. Existing accepted tasks without
pinned inherited numeric limits cannot delegate. Preserve all lineage, tombstones,
spent units and uncertain reservations on rollback.

Both frozen full quality suites pass 184 tests with 224 explicit integration
skips each. All 30 distinct selected real Linux cases have passing latest outcomes:
eight delegation, four root/parent, two cancellation, three trusted-worker,
three scheduling, five work and five restricted-stopping cases. Native/Linux builds
and matching wheel hashes pass; all 114 installed source/resource hashes match on
both platforms. Owner child CLI syntax passes. All final regression commands exit
zero. The full eight-case delegation matrix passed before the final test-only
asynchronous-observation adjustment; it was not repeated afterwards. Final Linux
quality and selected regressions use the final source, as the evidence records.

The [acceptance mapping](../evidence/19/acceptance-mapping.json),
[qualification record](../evidence/19/qualification.json),
[PR evidence and exact commands](../19-pr.md),
[original failure follow-up](../follow-ups/19-local-qualification-observations.md)
and [operator guide](../../../docs/toolchain/delegation.md) retain the boundaries.
This ticket contributes component slices of A09/A29/A48/A54/A56/A57/A73; it does
not declare those whole gates or M3 complete. In particular, the final-unit race
uses two descendant requests from one authenticated provider; the two-distinct-
participant A48 scenario remains with integrated qualification. Generic adapters,
full rootless service topology, active-stream revocation, workloads, soak and
release gates remain pending. No Actions or paid infrastructure used; dependencies
and locks are unchanged, and no new audit was run. Interactive owner CLI transport
is not separately qualified. Stop after creating the PR; do not merge or claim 20.
