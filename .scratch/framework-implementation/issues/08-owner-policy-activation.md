# 08: Activate and enforce owner policies

Type: task
Status: ready-for-agent
Blocked by: 07
Milestone: M2
Execution: Merged in PR #9 after independent review and local macOS/Linux qualification.
Updated: 2026-11-07

**What to build:** An owner can review and explicitly activate immutable policy/limits definitions that determine permitted runtime actions outside planner reasoning.

## Acceptance criteria

- [x] Strictly parse and normalise TOML, reject unknown/duplicate/coerced or executable constructs, and use semantic digests unaffected by cosmetic formatting.
- [x] Registering a definition does not activate it; exact policies, limits, methods and handler identities require owner-authorised activation/revocation with command/revision controls.
- [x] Missing permissions/facts and failed required checks deny; deny dominates approval/allow and require-approval dominates allow; no grant bypasses mandatory identity or membership checks.
- [x] Enforce the approved default limits and tighter inherited constraints; changed policy invalidates unconsumed authority without resetting usage/deadlines or erasing committed reservations.
- [x] Unimplemented or unavailable optional decision checks fail closed; executable custom checks are enabled only through the later approved decision-worker boundary.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A18, A30, A64, A65, A67, A70, A80. This ticket contributes its stated slice of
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

- 2026-11-06: Claimed after ticket 07 merged as `8198e206838cab1a6d71ed957779da2cad6bd662`. Authorized TDD seams: public HTTP/SDK/CLI and explicit real PostgreSQL/Keycloak compatibility harness. Installed typed facts and activation slots follow the conservative defaults documented with this implementation; later broker, approvals, workers and renewal execution remain unavailable.

## Answer

Local implementation candidate on `codex/08-owner-policy-activation`, based on
merged ticket 07 `8198e206838cab1a6d71ed957779da2cad6bd662`. The
[operations guide](../../../docs/toolchain/policies.md) records installed registry
names/types, activation slots, security boundaries, migration/grants, fixed-limit
rejections, missing-body restore and deferred execution/accounting.

Implemented immutable owner-private registration/review, explicit revisioned
activation/revocation and pagination through the existing HTTP contracts, SDK and
CLI. Strict bounded TOML and semantic identities reject unknown/coerced/executable
content. Runtime-controlled typed conditions fail closed on unknown facts,
unavailable custom checks and unmatched permissions. Deny and approval precedence
are independent of model reasoning. Transaction-local snapshots fence changed
policy; exact pinned method/handler revocation retains distinct active replacements.

Migration `0005_policy` keeps arbitrary private definition bodies only in payload
storage, with safe references and lifecycle in control. Revocation retains the
existing independent control and administrative payload reserves. Exact reviewed
re-registration can repair a missing body with a new command without activating
it or clearing revocation. Limits preserve original inputs and use field-specific
inheritance plus combined invariants; fixed physical alternatives explicitly fail
activation. Later grants, broker effects, budget/task accounting, workers, and
renewal execution stay unavailable.

| Acceptance ID | Local evidence and implemented slice | Remaining actual/integrated gates |
| --- | --- | --- |
| A18 / A30 | Public evaluator tests: deny dominates, approval outranks allow, unknown facts/checks fail closed; guard never treats a stray approval as permission | Actual policy harness; exact grant consumption in 10 and integrated security in 35 |
| A64 | Strict TOML/typed registry and immutable semantic identity; owner API/SDK/CLI register/review/CAS/revoke; safe self-reference digest | Actual scope/role/CAS/pinned identity/restore harness and later installed code boundary |
| A65 | Eager missing-fact failure including negation/branches; optional unavailable custom checks deny; no matching path denies | Actual transaction guard checks; restricted custom workers in 20 and integrated security in 35 |
| A67 | Exact approved defaults, typed invariant checks, field-specific inheritance; no context/counter/deadline reset API | Actual limits profile harness; allocation/retry/provider/deadline behavior in 09/11/13/18/36 |
| A70 | Desired-capacity admission guard preserves committed count; fixed control/host alternatives rejected; existing reserves retained | Actual storage rollback/safety lane harness and physical job/draining behavior in 16/36 |
| A80 | Typed SDK/CLI owner routes, exact response binding, fresh proofs, command dedup/CAS and bounded pagination | Actual HTTP/SDK/MFA-native CLI, role and restart suite; later commands in their owning tickets |

TDD at the authorised public SDK and installed compatibility seams began with
missing parser/evaluator/client failures, then passed each slice. A separate UTC
`in` test failed on textual timestamp comparison before conversion was corrected
to instant comparison. Local full frozen verification at the initial source
candidate passed **132 tests**, with **80 explicit Linux-only skips**, in **66.91s**;
Ruff, strict mypy across **88 files**, imports and authoritative contracts/OpenAPI/
specification also passed. Subsequent boundary hardening and final commands/results
are recorded below before handoff.

The real policy suite and all existing actual Linux regressions remain pending.
GitHub Actions quota is exhausted; no push, PR publication or workflow trigger
will occur while the user's constraint holds. The existing service matrix is
prepared to run `policy` independently when execution is authorised. This ticket
is not merge-qualified and claims no whole acceptance, workload, soak or release
gate. Hardware 38/39 remains pending and 40 blocked.

Final local commands (frozen CPython 3.14.7; authorised localhost socket access):

```sh
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/python tools/check.py
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv build --no-build-isolation --offline
```

Final local result: **132 passed, 81 explicit Linux-only skips in 56.83s**, including
five public policy tests; **13** new actual policy cases remain unexecuted. Ruff,
strict mypy (88 files), imports and authoritative contracts/OpenAPI/specification
pass. Source/wheel builds pass; archive inspection confirms the exact packaged
schema/reference limits and new migration, with no runtime/venv/password/key
artifacts. The warning about a source-local cache did not result in its inclusion.
Independent review and actual Linux qualification remain pending. Commits include
`[skip ci]`; no remote push, PR or Actions run was triggered. User approved a
separate local supported Linux VM for qualification; parent coordinates its setup.


### Independent review corrections

The fresh Standards axis found a P1 restored-body identity check gap and an
advisory P3 duplicated guard preamble; the fresh Spec axis found the same P1
identity gap and P2 scalar coercion through canonical JSON. Corrections centralise
SDK/restore `verify_definition`, recompute every retained body digest and check its
kind before use, preserve original integer/float scalar types before strict
validation, validate policy/limits SDK input before canonical wire encoding, and
share the schema/clock/storage guard preamble without changing lock order.

Public regressions first failed on `schemaVersion=1.0`, float-valued integer
limits, SDK canonicalisation and the missing immutable-body verifier, then passed:
**7 policy tests in 1.20s**, plus Ruff and strict mypy (88 files). The explicit
real suite now has **14** cases, adding a restore fault that substitutes an allow
body for an activated deny body. Actual execution remains pending. Final full
local requalification/build of this correction and both independent delta reviews
are pending at commit handoff; prior whole-suite counts above describe the
initial source candidate rather than this corrected head.


### First real supported Linux policy run

The supported local Ubuntu 24.04/Docker run reached **11 passed, 3 failed** in
58.76s. No hosted Actions were used. One role-denial fixture attempted an invalid
network-administrator registration by retaining owner bindings; the database
correctly rejected it. The fixture now installs a valid role-specific scope and
exclusive bindings atomically and restores the exact original registration.
The production database constraint and owner-authentication expectations are
unchanged. The other failures require separate diagnosis: a storage test's initial
authorised activation received 401, and the runner reused a native credential
store with a different random keyring password. Parent is correcting the latter
runner setup and rerunning the real boundary; 401 is not retried or weakened.
Local fixture-edit checks: Ruff, strict mypy (88 files), and 7 policy tests pass;
14 actual cases remain explicitly skipped on macOS. This is red/green progress,
not passing whole-suite or release evidence.


- Follow-up Standards review strengthened the agent denial fixture: its stored
  scopes deliberately retain `owner:policy:manage` and `owner:records:read` alongside
  the agent's network scope, while its token already has the owner-management
  scope. This adversarial misconfiguration must still fail authoritative role
  isolation; a missing scope alone cannot satisfy the case. Administrator bindings
  remain valid, and all original registration fields are restored exactly.


### 2026-11-07 continuation and review corrections

The user authorises publishing and merging validated PRs without further approval,
while keeping hosted Actions unused because quota is exhausted. This supersedes
the earlier temporary no-push/no-PR restriction recorded above. Source, evidence
and squash-merge commits carry `[skip ci]`.

The retained exact-head `e702cf8` Linux evidence was verified: 82 unique real
integration cases passed (14 policy, 13 authority, 11 delivery, 13 service/directory,
31 identity/native credentials). Three repeat policy suites and one authentication
stress case also passed. These historical reports are not substituted for changed
source qualification.

Fresh independent Standards and Spec reviews identified SDK activation revision
coercion (`0.0` became `0` under canonical JSON) and numeric-fact overflow. Public
regressions failed before correction, then passed after `901c1c3`. The SDK rejects
float, Boolean and string revisions before transport; oversized/nonfinite numeric
facts deny without crashing. Both independent delta reviews now report zero
residual findings; see [review](../reviews/08-code-review.md).

Corrected source passes the full frozen local `tools/check.py`: **135 passed,
82 explicit Linux-only skips in 60.28s**; formatting, Ruff, strict mypy (88 files),
import boundaries and authoritative contracts/OpenAPI/specification pass. The
initial sandboxed attempt could not bind loopback sockets; rerunning with local
socket access passed without weakening the tests. Frozen source/wheel builds and
archive inspection pass: packaged schema, limits and migration are present; no
private runtime or key artifacts were included.

Corrected local Ubuntu 24.04 qualification passes **22 policy cases** (8 public
regressions plus all 14 real policy cases) and **13 live-authority cases**.
Refreshed frozen Linux dependency audit reports no known vulnerabilities. Final
delivery (11), service/directory (13) and identity/native-credential (31) regressions
also pass. The latter intentionally skips 51 cases already run in other suites.
All **82 unique real Linux integration cases** pass on the corrected source.

The [safe qualification summary](../evidence/08/qualification.json) records exact
source and report hashes; [PR evidence](../08-pr.md) includes complete commands,
profiles, counts and durations. Hosted Actions were not used. The VM is component
qualification only, not reference hardware, production rootless, workload, soak
or release qualification. Tickets 38/39 and the dependent 40 remain pending.

- 2026-11-07: [PR #9](https://github.com/pedrodcp/mycelial-maf/pull/9) merged as `b736431c14ee9c38cde028bf11252117d9ed44d0`. All hosted Actions were skipped; local results are saved in the PR description and committed safe evidence. Tickets 09 and 11 are unblocked.
