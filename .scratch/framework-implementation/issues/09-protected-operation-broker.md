# 09: Broker protected operations with durable intent

Type: task
Status: ready-for-agent
Blocked by: 08
Milestone: M2
Execution: Merged in PR #10 after independent review and complete local/Linux qualification.
Updated: 2026-11-07

**What to build:** A registered protected operation passes through the runtime broker, which records its exact intent before external I/O and exposes uncertain effects honestly.

## Acceptance criteria

- [x] Operation manifests fix destination origin/port/path families, method, schemas, secret handles and retry-safety classification; only the broker resolves credentials.
- [x] Enforce TLS, bounded requests/timeouts, disabled redirects/environment proxies and DNS/connection-address validation including IPv6/mapped IPv4; deny forbidden destinations unless exactly approved.
- [x] Persist canonical intent and one dispatch claim before I/O, and recheck applicable context, authority, membership, policy, deadlines and limits immediately before sending.
- [x] Use an isolated side-effect test ledger to prove repeated submission does not redispatch and lost/failed responses retain unknown effect state rather than assert non-execution.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

## Answer

Implemented immutable installed operation manifests, an explicit default-closed
context seam, bounded verified HTTPS with DNS/socket-address validation, durable
private intent/result storage and one non-reclaimable dispatch claim. Stable
action keys bind task/operation across replacement jobs; changed submission
conflicts, and a removed adapter does not hide retained evidence. Raw parameters,
paths, keys, intents, responses and receipts remain outside control backups.
Migration `0006_broker` and explicit least-privilege grants require a coordinated
operator upgrade; no runtime DDL or new production worker action route is enabled.
See the [operations guide](../../../docs/toolchain/broker.md).

Independent Standards and Spec reviews identified malformed response wrapping and
a synchronous authority-guard deadline overrun. Standalone shared strict JSON
parsing and cancellable bounded guard waiting correct both. Canonical UTC
projection, restored metadata binding and early duplicate lookup are also covered
by regressions. Both [review axes](../reviews/09-code-review.md) now report zero
residual findings at `e3f8d3837180e0e33fe73a8a5163499bed0db779`.

Full frozen local checks pass **140 tests**, with **99 explicit Linux-only skips**
in 76.14s; formatting, Ruff, strict mypy (95 files), imports and authoritative
contracts/OpenAPI/specification pass. Frozen source/wheel builds and archive
inspection verify contracts, reference limits, broker and migration without
private runtime/key artifacts. The frozen Linux dependency audit is clean.

The real Linux broker run passes **22 cases** (5 public transport/manifest tests
and 17 PostgreSQL/membership/HTTPS integration cases) in 102.10s. They include lost
and failed responses, exact repeat/conflict, overlapping submissions, replacement
job/new broker, substituted/missing restored bodies, policy/approval/generation/
deadline/principal/membership withdrawal after claim, tighter limits using original
context start, timezone, malformed JSON, after-effect crash, quota rollback and
the default-closed boundary. Policy regression adds 14 passes in 72.33s. Authority (13; 227.16s), delivery (11; 135.82s), service/directory
(13; 396.24s) and identity/native credentials (31; 128.10s) regressions also pass.
All **99 unique real Linux integration cases** pass; the identity-only run skips
68 cases already qualified in other suites. The [safe qualification summary](../evidence/09/qualification.json)
records exact source and artifact hashes. This implementation is merge-qualified. [PR evidence](../09-pr.md) records exact
commands, source, profile and current results; no hosted Actions were used.

This is the explicit installed compatibility slice of A06/A53/A66/A67. Production
worker/session authentication, exact approvals, admission, recovery, streaming and
whole acceptance/workload/soak/release gates remain in their owning tickets.

- 2026-11-07: [PR #10](https://github.com/pedrodcp/mycelial-maf/pull/10) merged as `bdf35d10e01112c172faee40a0cbc51ceb84dae9`. Local results and safe evidence are saved; no hosted Actions were used. Ticket 10 is unblocked and claimed.
