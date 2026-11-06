# 04: Start isolated, authenticated services

Type: task
Status: ready-for-agent
Blocked by: 02, 03
Milestone: M1
Execution: Complete; PR #5 merged into develop.
Updated: 2026-11-06

**What to build:** An operator can start one-agent runtime instances and a separate network service, inspect safe diagnostics, and manage each service only through its authorised identity boundary.

## Acceptance criteria

- [x] Provision private per-agent, network and IdP databases/credentials with separate migrators, parameterised access, bounded ordinary/control pools and no worker database access.
- [x] Startup checks schema compatibility and required secret/TLS configuration; explicit operator migration succeeds while runtime DDL and cross-owner database access are denied.
- [x] Protected management operations enforce stored principal/owner/network relationships, exact path/body bindings, command-content deduplication and expected revisions.
- [x] Health/readiness and diagnostics expose only permitted safe state; errors, pagination and logs obey the approved bounds and reveal neither credentials nor foreign-record existence.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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

- 2026-11-06: User explicitly authorised ticket 04 pushes and PR creation. [PR #5](https://github.com/pedrodcp/mycelial-maf/pull/5) targets `develop`. Independent Standards/Spec reviews resolved command-ID validation, durability probes, reserved TLS sockets, cancellation accounting, early rate admission and dependency-fault classification. Full local checks pass 104 tests; 38 Linux-only cases are explicitly skipped. Final Linux service qualification passes 7/7 and existing identity qualification passes 31/31; Linux/macOS quality checks pass.

## Answer

Implemented one-instance service processes, separate public/control TLS listeners,
private PostgreSQL runtime/migrator roles and explicit operator provisioning,
migration and trusted principal bootstrap. The [service guide](../../../docs/toolchain/services.md)
records exact configuration, public CLI/SDK usage, limits, reproduction and
qualification boundaries. The [independent review](../reviews/04-code-review.md)
records findings/fixes and zero remaining actionable findings on each axis.

| Acceptance slice | Implemented and verified behavior | Deferred boundary |
| --- | --- | --- |
| A17 | Real MFA/native owner SDK/CLI diagnostics; registered principal, scope and stored owner/agent authorization; safe schema-only output | Membership/goals/tasks/approvals and planner context in their owning tickets |
| A25 | One configured agent per Python service process/container; separate network service and instance/owner database binding; distinct mounted runtime credentials | Full supported topology and worker deployment qualification |
| A58 | Existing real JWT/DPoP verifier integrated with stored issuer/subject/client/kind/resource mappings; replay denial across restart; foreign diagnostics concealment; required issuer outages use 503 | Later mutation/enrollment/live membership routes and integrated role-denial qualification |
| A78 | Per-agent/network/IdP DB roles; separate operator/migrator and DML-only runtime access; verified TLS; fixed ordinary/control pools; runtime DDL/migration and cross-database/owner denials; concurrent revisions/rollback/dedup | No worker launch or credential path enabled; actual worker DB-denial tests in worker/topology tickets; atomic live authority changes in 07 |
| A80 | Same diagnostics HTTP/SDK/CLI schema and safe failure/exit semantics; bounded JSON/page value types; canonical command-ID/content/revision transaction harness | List APIs, domain mutation surfaces, receipts and cancellation behavior in later tickets |

Final local commands (standard CPython 3.14.7, macOS arm64):

```sh
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/python tools/check.py
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv build --no-build-isolation --offline
```

At code commit `696a856`, full pytest passes **104 tests**, **38 explicitly skipped**
(37.31 s); Ruff formatting/lint, strict mypy (52 source files), import guard,
contract/OpenAPI/specification checks and both distribution builds pass. Loopback
TLS/browser tests run with approved socket access. Distribution inspection checks
39 wheel/180 source entries, migration inclusion and absence of private runtime,
cache and secret artifacts. Changed documentation relative links and
`git diff --check` pass.

At `696a856`, [final real Linux service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566615)
passes **7 tests, 0 failures, 0 errors, 0 skips** (218.391 s). This includes
real PostgreSQL TLS/privilege/pool denials, DML-only Keycloak with runtime DDL
and application-to-IdP DB denials, two-process command races, rollback, hardened
service container state, reserved control sockets under ordinary saturation,
replay across restart, native SDK/CLI diagnostics and actual stopped-service
503/exit-7 behavior, separate owner cluster and schema/durability/database outage
recovery. [Existing real identity qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566581)
passes **31 tests**, zero failures/errors (199.662 s); its seven service cases are
explicitly skipped because they run in the dedicated job above.
[Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566610)
also passes, including frozen builds, dependency audit and license/native inventories.

Pinned fixture images, Java/provider configuration, operator/runtime roles and
exact reproduction are in the service guide and workflow. Safe public manifests
retain provider SHA-256 `81fb7d085bf2475a9dcac29c85901b789b5921bafbf951cd15b489a26e2b4db3`,
service wheel SHA-256 `0f8d25f08109237ed0883bd3d2f7000a25a5d335ccd386e85e9c105349da3b18`
and seccomp SHA-256 `6416b47770785a41ac59073cdc77d9fe98517df2799dc83ef207e622de3053f6`.
No private fixture/keyring/token/key/configuration data is uploaded.

This is ticket 04's contribution to A17/A25/A58/A78/A80, not full cross-cutting
acceptance or release approval. Business routes remain unavailable; restricted
worker profile remains unready. The Linux harness uses host networking and the
approved binary libpq extra: it does not establish rootless topology, production
C-driver/native-image security or actual worker isolation. These remain assigned
to 15/34 and integrated qualification tickets. Live authority mutation fencing
remains in 07, delivery/coordinator quota integration in 06. No deployment or PR
merge has been performed.

[PR #5](https://github.com/pedrodcp/mycelial-maf/pull/5) targets `develop` and awaits user review. Ticket 05 starts after review and integration.

- 2026-11-06: User reported the merge; GitHub confirms PR #5 merged at `5ead0107e8a6845bd90f049b7573474fe3aaf711` (10:57:57 UTC). Ticket 04 is integrated and ticket 05 is unblocked.
