# 06: Deliver messages durably under bounded capacity

Type: task
Status: ready-for-agent
Blocked by: 05
Milestone: M1
Execution: Implemented, independently reviewed and qualified; awaiting PR review/integration.
Updated: 2026-11-06

**What to build:** Authenticated messages receive durable receipts and survive duplicate delivery, notification loss and coordinator restart within explicit storage and processing limits.

## Acceptance criteria

- [x] Bind incoming command/message/source-event identities to authenticated principals and canonical content; identical retries return the same record and changed content conflicts.
- [x] Persist inbox/outbox records before acknowledging receipt, with transactional claims, leases and generations; a stale coordinator cannot dispatch after leadership loss.
- [x] Recover due durable work after reconnect or missing notifications within the selected polling interval, without holding transactions across remote I/O or human waits.
- [x] Enforce per-principal/global inbox/outbox and logical-storage admission limits plus physical-disk thresholds atomically; overload preserves reserved control processing and live safety records.
- [x] Verify storage loss and simultaneous startup do not acknowledge unrecordable work or fabricate business acceptance/execution from a receipt.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A04, A13, A21, A59, A70, A78, A80. This ticket contributes its stated slice of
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

- 2026-11-06: Claimed from merged ticket 05 on `codex/06-durable-bounded-delivery`, fixed review base `b6ec0330c0c90509eb5be5893f3ac16b94fd9d68`. User authorised defaults. TDD seams: authenticated HTTP/SDK/CLI for owner events and receipts; explicit PostgreSQL delivery/coordinator compatibility harness for peer envelopes, atomic inbox/outbox, fencing, overload and restart. Peer relationship/live-authority gates remain fail-closed until their owning tickets.

- 2026-11-06: Candidate `28314e3` completed independent Standards/Spec reviews with zero remaining actionable findings. Review corrected ordinary event ingress, degraded control startup and storage/disk lock order. Full local frozen checks passed 123 tests (54 explicit Linux-only skips before the final additional lock-order case), strict mypy, Ruff and contracts. Frozen distributions include the new migration and exclude runtime/password artifacts. Final real PostgreSQL/Keycloak qualification remains in progress; no PR raised yet.

## Answer

Implemented on `codex/06-durable-bounded-delivery`, targeting `develop`. Final
qualification evidence is recorded below before PR creation; this contribution
does not complete M1 or integrated acceptance/release gates. The
[delivery operations guide](../../../docs/toolchain/delivery.md) covers provisioning,
source registration, monitor credentials, origins, SDK/CLI, recovery and limits.
The [independent review](../reviews/06-code-review.md) records the Standards and
Spec findings and their verified corrections.

Owner event publication uses the ordinary/public listener, fresh DPoP and a
separately scoped registered owner publisher/source/type. It commits canonical
content, retained payload, original receipt, sequence and quota together before
202. Identical source/message retries return their original record; changed
content conflicts. Peer receipt persistence remains an explicit compatibility
seam until live authority/request relationships land. No receipt claims task
acceptance, execution, achievement or confirmed stopping.

A new holder UUID and monotonically fenced PostgreSQL generation establish one
10-second coordinator lease, renewed every two seconds. The service polls every
second; notifications are hints. Trusted local processing commits inbox markers
and immutable outbox intents in one transaction. Dispatch commits uncertainty
before remote I/O and settles only an exact matching receipt under the current
claim/attempt generation. Lost replies retain outstanding quota and retry only
the same idempotent protocol message. PostgreSQL's infinite lease sentinels stay
inside SQL; the adapter projects only fields it can safely deserialize.

Global inbox/outbox admission is each 10,000 rows, each publisher is limited to
1,000 outstanding rows, and retained logical payload/control bytes are bounded.
Ordinary control use stops at 124 MiB, leaving 4 MiB of the 128 MiB total for
trusted existing control updates; payload remains 256 MiB. Fresh PostgreSQL-node
telemetry gates new admission at 80% disk and new processing/dispatch at 90%.
Readiness/owner diagnostics degrade independently of hard startup invariants,
so control startup and existing safety writes survive high/stale/missing disk
telemetry while unrecordable writes still fail closed. Storage-before-disk lock
ordering serializes admission and monitor changes without the reviewed deadlock.

Migration `0003_delivery` is additive, forward-only and operator-run. Runtime
never migrates or expands its grants; it cannot install source bindings or forge
disk evidence. Existing installations explicitly migrate, grant reviewed DML and
run a separate PostgreSQL-node monitor. Live revocation is 07; protected business
operations, acceptance/execution, event planning, cancellation, retention/restore,
supported topology and full qualification remain in their owning tickets.

| Acceptance ID | Ticket 06 evidence | Remaining integrated boundary |
| --- | --- | --- |
| A04 | Original receipt survives reconnect/restart; durable pending work and uncertain sends recover without invented execution results | Task progress/results and interrupted execution in 13/14/18/34 |
| A13 | Real database outage refuses new unrecordable events; recovery returns committed receipts and preserves receipt sequence | Network-dependent live authority and general external-effect reconciliation |
| A21 | Actual owner HTTP event receipt, duplicate/conflicting/forged source checks; atomic local processing/outbox rollback and notification-free polling | Event-driven goal/planner processing in 22 |
| A59 | Actual issuer/DPoP protected ingress denies proof replay; fresh proofs preserve the original business receipt through SDK/CLI/restart | Integrated peer authorization and later allocation ledgers |
| A70 | Full queues/control bytes and 90% telemetry preserve a durable existing-control update; incomplete ordinary event uploads preserve authenticated diagnostics | Actual scheduler draining, revocation and task stopping in 07/16/17 |
| A78 | Simultaneous lease acquisition, old-generation dispatch denial, transaction rollback, monitor/admission lock ordering and real storage loss/restart | Worker supervision, all supported topologies and integrated concurrency qualification |
| A80 | Authoritative event/message/receipt shapes, content bindings, source scopes, typed SDK substitutions, native CLI and safe errors; receipt remains distinct from acceptance/execution | Later request/task/goal/cancellation surfaces |

Local commands used the frozen CPython 3.14.7 environment:

```sh
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/python tools/check.py
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv build --no-build-isolation --offline
.venv/bin/python -m pytest tests/test_delivery.py -q
```

Full local checks passed **123 tests**, **54 opt-in skips** before the final added
Linux lock-order case (56.71 s). The two initial localhost-bind failures were
sandbox restrictions; the full rerun with socket access passed. Final unit/SDK
checks pass **7/7**; Ruff, strict mypy across **73 files**, import boundaries,
contracts/OpenAPI/specification and source/wheel builds pass. Distribution checks
confirm the new migration, exact authoritative packaged schema and no private
runtime/password artifacts. The final CI quality run covers the added Linux case
as an explicit opt-in skip rather than misrepresenting it as local qualification.

The Linux qualification uses the pinned issuer/PostgreSQL/Python service image,
Temurin compiler, actual private TLS roles and native Secret Service. It runs all
11 delivery cases before the existing 13 service/directory cases. The disposable
runner frees unrelated preinstalled SDKs to meet real disk headroom; it never
raises the 80% threshold or fabricates a low sample. Explicit disk faults pause
the real sampler synchronously, and the shared DB outage runs last to preserve
issuer-dependent test isolation. Only safe JUnit/public manifests are uploaded.

At final code/test candidate `1a8160234d4df2d12aca3ba9c6a2a82a723ca4f7`,
[real Linux qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42239845527)
passes **11 delivery tests** (177.664 s) and **13 existing service/directory tests**
(425.203 s): **24 total**, zero failures/errors/skips. Safe JUnit confirms both
suites. This includes actual owner HTTP/SDK/native CLI, DPoP replay/fresh retry,
all three degraded restart conditions, simultaneous startup, stale fencing,
unknown sends, both queue ceilings, payload/control bytes, storage outage and
monitor lock ordering.

[Final Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42239845553)
passes **123 tests / 55 explicit opt-in skips** on each OS, with Ruff, strict mypy,
contracts/imports, frozen builds, native/license inventories and a clean dependency
audit. Ubuntu tests: 61.97 s; macOS tests: 83.50 s. Source/behavior reviews conclude
zero actionable findings. Only tracker/evidence documentation follows this
qualified source candidate.

Safe manifests record provider SHA-256
`81fb7d085bf2475a9dcac29c85901b789b5921bafbf951cd15b489a26e2b4db3`,
service wheel SHA-256
`fc899fddc29cb7a3f119c9896beb9467880383636ba4ba2c2ebfb4aee5549a6f`
and seccomp SHA-256
`6416b47770785a41ac59073cdc77d9fe98517df2799dc83ef207e622de3053f6`.
Private fixture profiles, keys, tokens and native credential data are excluded from
uploaded evidence. This is component/compatibility evidence; no worker execution,
production deployment, whole acceptance gate, release or PR merge is claimed.
