# 07: Enforce live authority changes

Type: task
Status: ready-for-agent
Blocked by: 06
Milestone: M1
Execution: Complete; PR #8 squash merged into `develop` as `8198e20`.
Updated: 2026-11-06

**What to build:** Membership suspension, identity revocation and authority outages block affected fresh operations while preserving durable state and visible in-flight uncertainty.

## Acceptance criteria

- [x] Each protected cross-agent exchange verifies both applicable memberships online with fresh, exactly bound responses; no cached approval substitutes during network-service loss.
- [x] Process authenticated membership events and periodic reconciliation without allowing stale/reordered events to reinstate authority; connected work observes revision changes within the specified bound.
- [x] Known suspension/compromise blocks affected queued and fresh dispatch, preserves records and notifies authorised owners; reinstatement does not revive expired grants or terminal/suspended work.
- [x] Exercise issuer/client/proof-key rotation, bounded unknown-key refresh, clock trust failure and authority outages; document the unavoidable in-flight cross-host race without asserting confirmed stopping.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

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


- 2026-11-06: Final source `f2a60e7` passed both independent review axes and all
  frozen local, Linux/macOS quality, real identity and real service qualification.
  Prepared the feature PR against `develop`; integration remains a separate step.

- 2026-11-06: PR #8's repeated service run exposed a restart fixture race: its
  first revoked-client call returned 401, but after Docker restart plus a fixed
  two-second sleep the second call returned transient unavailability. The initial
  full pass below remains historical. The correction waits for an unrevoked
  owner's exact authenticated diagnostics and retained revocation marker, then
  requires the original publisher denial to remain 401 for each of three restart
  cycles. No production authorization or denial expectation is relaxed. The
  [PR's exact-head checks](https://github.com/pedrodcp/mycelial-maf/pull/8/checks)
  supply final qualification; they must pass before integration.

## Answer

Implemented on `codex/07-live-authority-changes`, targeting `develop`. The initially qualified
source candidate was `f2a60e74c54e2918bd937cf1a3864c908b6fcfc8`; the fixed review
base is merged ticket 06, `252dc3eeb4e3d3556453f71194979a87bedeafdd`.
[Operations and migration guidance](../../../docs/toolchain/live-authority.md)
and the [independent Standards/Spec review](../reviews/07-code-review.md) record
configuration, recovery constraints and verified source corrections.

Administrator `approve`, `suspend` and `remove` SDK/CLI commands use exact command
identity, canonical content and expected revision. Removed registration cannot
reopen. Each committed change also records an immutable private event intent.
A bounded, leased publisher uses its separately registered network-service
principal and fresh DPoP to deliver only to the affected agent's explicit
operator-pinned control origin. Missing credentials/receiver configuration leaves
the intent pending; uncertain replies preserve the same identity for retry.
Other counterparties receive minimal online status facts, never a broadcast of
private owner/principal/reason fields.

Each protected agent-to-agent delivery attempt checks both applicable memberships online with
exact query/network/agent/time bindings. Durable high-water revisions and
conflict holds invalidate existing permits; events never reinstate permission.
Learned denial survives another stale/conflicting member in the same response.
Reserved five-second active reconciliation observes the tested revision change
within ten seconds, including own status while suspended; a 51-observation case
checks cursor wrapping past an own-only final page. Historical event subjects
cannot consume an unbounded active scan.

Verified public issuer/client/signing-kid/proof context survives authentication
and is rechecked under the operator revoker's global storage lock at a protected
mutation or dispatch claim. Outbound permits additionally bind the explicitly
configured principal and assertion-key thumbprint, using invocation-local
metadata instead of shared last-token state. Operator-owned denials survive
restart; runtime cannot establish publishers or erase compromise records.
Application/database clock divergence denies fresh authority. A committed send
remains uncertain after reply loss, suspension or leadership loss; no transaction
claims to recall data or confirm remote stopping.

Migration `0004_authority` is forward-only and operator-run; runtime grants must
be reapplied explicitly. Raw administrative event/result bodies and membership
reasons stay in payload storage, with only safe references/digests/lifecycle in
control storage. The nonempty legacy upgrade preserves reasons and canonical
accounting in batches of 100 or rolls schema/data/version back when payload
headroom is unavailable. User approval on 2026-11-06 reserves 4 MiB within the
existing 256 MiB payload allowance for bounded safety content: ordinary growth
stops at 252 MiB. Independent ordinary/total control limits remain 124/128 MiB.
Non-growing bookkeeping still works while a reserve is occupied; exhausting an
overall ceiling denies the update without receipt or revision advancement.

| Acceptance ID | Ticket 07 evidence | Remaining integrated boundary |
| --- | --- | --- |
| A12 | Both memberships queried per attempt; authenticated exact-bound events; queued mutation/dispatch denial; owner diagnostics; real active-pair ten-second observation and 51-subject cursor regression | Later peer business/broker/task/worker boundaries and whole-load timing in 09/13–18/34–39 |
| A13 | Real network-service outage holds new exchanges without cached approval; durable pending/uncertain records and restart; storage/telemetry regression suite and atomic migration denial | Whole-system external-effect reconciliation and supported topology gates |
| A61 | Stale/reordered events cannot reinstate; event/live same-revision conflicts persist and fence old permits; newer live status alone can clear a coherent hold | Grants, terminal tasks and suspended goals do not exist in this slice; expiry/nonrevival must also pass their owning 08–18/23 tickets |
| A63 | Real issuer/client/proof rotation and native identity compatibility; bounded unknown-key refresh; durable proof/client compromise; exact signing-kid/client/proof/assertion binding; clock distrust and authority outage | Integrated authority lifecycle across worker/broker/disclosure/restore boundaries |

Public HTTP/SDK/CLI and explicit PostgreSQL/Keycloak compatibility seams remain
the authorized test boundaries. Peer work/task/policy/worker routes remain closed;
this contribution does not claim whole acceptance, workload, soak or release
qualification. Tickets 38/39 remain pending unavailable reference hardware and
40 remains blocked on their evidence, as the user directed.

Commands use the frozen CPython 3.14.7 environment:

```sh
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/python tools/check.py
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv build --no-build-isolation --offline
.venv/bin/python -m pytest tests/test_live_authority.py tests/test_delivery.py -q
```

At the initially qualified source `f2a60e7`, the complete local check passes **127 tests** with
**68 explicit Linux-only skips** in **60.86 seconds**, plus Ruff, strict mypy
across **79 files**, imports, authoritative schemas/OpenAPI/specification and
source hygiene. Frozen wheel/source builds include the new migration/publisher,
match the exact packaged protocol schema, and contain no private runtime,
password or key artifacts. Local sandbox socket denial required the authorized
full rerun with localhost access; no checks or qualifiers were weakened.

[Initial Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42252825078)
passes both platforms, including frozen builds and dependency audits.
[Initial real identity compatibility](https://github.com/pedrodcp/mycelial-maf/actions/runs/42252825045)
passes **31 actual tests** in **198.093 seconds**, with zero failures/errors and
37 explicit skips for the separately executed service cases. This includes actual
issuer/client/proof rotation, human assurance and native credential checks.

[Initial real Linux service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42252825113)
passes **13 authority compatibility cases** (266.763 s), **11 delivery cases**
(160.345 s), and **13 service/directory cases** (458.314 s): **37 total**, zero
failures, errors or skips. The authority suite uses actual PostgreSQL/Keycloak/TLS
for applicable public flows and explicitly scoped external-response/clock fault
adapters for adversarial compatibility cases. Safe JUnit confirms every suite.
Combined with the separate identity run, **68 actual Linux integration cases**
passed. This is component evidence, not reference workload or release evidence.

Safe public manifests record service wheel SHA-256
`aa47318f207b3c185469e27c321ef3aff790339159670f4a29151bdfa186b3da`,
issuer provider SHA-256
`81fb7d085bf2475a9dcac29c85901b789b5921bafbf951cd15b489a26e2b4db3`,
and seccomp SHA-256
`6416b47770785a41ac59073cdc77d9fe98517df2799dc83ef207e622de3053f6`.
Only safe JUnit/public manifests were uploaded; private fixture profiles, native
credential stores, passwords, keys and tokens are excluded. Both independent
review axes report zero actionable findings at the qualified source. Only
tracker/review/operations documentation follows that candidate.


### Restart fixture and CI correction

The real Linux failing loop was `test_persisted_client_compromise_denies_unexpired_tokens_after_restart`
in [PR service run 42255922329](https://github.com/pedrodcp/mycelial-maf/actions/runs/42255922329):
12 authority cases passed, but the post-restart request returned
`temporarily_unavailable` before the test's expected authenticated denial.
Docker is unavailable locally, so the same unattended pinned Linux harness is the
red/green loop. Source inspection establishes the fixture's timing assumption,
not the precise transient server/issuer/database cause. The correction reuses the
existing 60-second, no-proxy, TLS/container-liveness readiness loop with an
unrevoked owner probe; only transient availability is retried. Malformed replies,
wrong agent/security facts, authentication failures and the revoked publisher's
separate strict 401 assertion still fail immediately.

The service workflow now qualifies authority, delivery and service/directory suites
once each in isolated matrix jobs, with the same pinned image, real disk headroom,
DBus/native credentials, timeouts and safe per-suite evidence. A stable workflow /
head-repository / head-branch concurrency key coalesces duplicate push/PR runs.
No suite, profile, threshold or security check is omitted. Final results for this
correction belong to [PR #8's exact-head checks](https://github.com/pedrodcp/mycelial-maf/pull/8/checks)
and its PR evidence, rather than a new documentation commit merely recording its
own CI. The earlier run links and hashes above are historical, not claims for the
corrected head.

- 2026-11-06: [PR #8](https://github.com/pedrodcp/mycelial-maf/pull/8) merged at 17:17:59Z as `8198e206838cab1a6d71ed957779da2cad6bd662`. Both final review axes reported zero findings; all six CI jobs passed. Final [quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42258320183), [identity](https://github.com/pedrodcp/mycelial-maf/actions/runs/42258320193) and [service](https://github.com/pedrodcp/mycelial-maf/actions/runs/42258320357) checks establish corrected-head qualification: 13 authority (244.711 s), 11 delivery (177.453 s), 13 service/directory (570.206 s), and 31 actual identity cases (189.068 s; 37 separately run service skips). Full local check: 127 passed, 68 explicit Linux-only skips, 60.35 s. Earlier results above remain historical.
