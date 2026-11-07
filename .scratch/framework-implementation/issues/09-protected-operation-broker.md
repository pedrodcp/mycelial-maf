# 09: Broker protected operations with durable intent

Type: task
Status: ready-for-agent
Blocked by: 08
Milestone: M2
Execution: Claimed; implementing the installed broker and real side-effect compatibility harness.
Updated: 2026-11-07

**What to build:** A registered protected operation passes through the runtime broker, which records its exact intent before external I/O and exposes uncertain effects honestly.

## Acceptance criteria

- [ ] Operation manifests fix destination origin/port/path families, method, schemas, secret handles and retry-safety classification; only the broker resolves credentials.
- [ ] Enforce TLS, bounded requests/timeouts, disabled redirects/environment proxies and DNS/connection-address validation including IPv6/mapped IPv4; deny forbidden destinations unless exactly approved.
- [ ] Persist canonical intent and one dispatch claim before I/O, and recheck applicable context, authority, membership, policy, deadlines and limits immediately before sending.
- [ ] Use an isolated side-effect test ledger to prove repeated submission does not redispatch and lost/failed responses retain unknown effect state rather than assert non-execution.
- [ ] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [ ] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A06, A53, A66, A67. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M2: Collaboration and approvals](../../framework/issues/03-collaboration-and-approvals.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-07: Claimed after ticket 08 merged in [PR #9](https://github.com/pedrodcp/mycelial-maf/pull/9) as `b736431c14ee9c38cde028bf11252117d9ed44d0`. The implementation uses the specified installed compatibility seam: approved manifests, broker submission/inspection and an isolated HTTPS side-effect ledger with real PostgreSQL. No worker action API is exposed before the authenticated worker/session boundary in ticket 14. Missing context authority fails closed. Local validation and independent review replace hosted Actions; results go in the PR description.
