# 05: Enroll agents and discover exact capabilities

Type: task
Status: ready-for-agent
Blocked by: 04
Milestone: M1
Execution: Merged into develop via PR #6 on 2026-11-06.
Updated: 2026-11-06

**What to build:** An agent requests network admission, an authorised administrator approves it, and approved participants publish and discover exact capability contracts.

## Acceptance criteria

- [x] Enrollment cannot assign owner, identity or administrator authority; membership is revisioned and restricted to one network per participating agent with one current administrator.
- [x] Requested/unapproved members have only the documented enrollment/status visibility; ordinary agents cannot inspect the administrator review queue or foreign owner data.
- [x] Validate and canonically identify capability definitions using their exact name/version/digest and bounded local-only schemas; reject malformed or conflicting publications.
- [x] Directory filters/cursors/pages are bounded and exact contract bodies are fetched separately; endpoint changes preserve stable agent identity and never substitute another contract.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A01, A02, A17, A24, A40, A80. This ticket contributes its stated slice of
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

- 2026-11-06: Claimed on `codex/05-membership-and-directory` from `develop` at `5ead0107e8a6845bd90f049b7573474fe3aaf711`. User approved public HTTP/SDK/CLI and real PostgreSQL/Keycloak service test seams and this final review base. Worker execution and live revocation remain in later tickets.

- 2026-11-06: User approved aligning membership command reasonCode with the record maximum (256 characters), and membership creation at revision 1 with absent expected revision 0. Contracts and the generic revision rule now explicitly agree.

- 2026-11-06: First vertical slices implement bounded immutable capability definitions, real network authentication/ingress, requested enrollment, administrator admission transactions, status visibility and query-bound directory paging. A saturation regression reproduced control starvation (429) from eight stalled public lookups; separate bounded ordinary/control execution and authentication pools now preserve the control lane. Targeted directory/service/identity tests: 56 passed; Ruff, strict mypy (62 files) and all contract verifiers pass. Real Linux network qualification remains pending; endpoint publication and the CLI are still in progress.

## Answer

Implemented on `codex/05-membership-and-directory`; [PR #6](https://github.com/pedrodcp/mycelial-maf/pull/6)
was merged into `develop` on 2026-11-06. The
[configuration and reproduction guide](../../../docs/toolchain/directory.md)
documents the public/control routes, protected agent profile, SDK/CLI, explicit
operator migration/grant upgrade and resource limits. The [independent review](../reviews/05-code-review.md)
reports zero remaining actionable Standards and Spec findings.

Trusted bootstrap owns issuer/subject/client/principal/agent/owner/network
relationships and the sole administrator. Enrollment creates requested
membership at revision 1, retains absent revision 0 for creation comparison, and
cannot promote identity or authority. Requested agents see only their own
status; approval requires current administrator MFA. Requested admissions can
be rejected; live changes to admitted membership remain unavailable until 07.
The approved reason-code correction bounds both command and record to 256
characters, with explicit 256-accepted/257-rejected HTTP/SDK regression coverage.

Capability definitions retain the entire RFC 8785 canonical semantic body under
its SHA-256, exact provider/name/version and immutable natural key. Bounded local
schema bundles validate in a fixed resource-limited helper without credential
inheritance or remote retrieval. Publication does not install code. Endpoint
publication preserves stable identity and uses expected revisions, caller-retained
command IDs and committed replay results. Directory pages contain bounded
metadata and caller/filter-bound continuations; separate exact contract retrieval
handles Unicode/reserved selectors without substitution. SDK/CLI validate typed
responses and expose safe role-specific errors.

Migration `0002_directory` adds the private network records and per-publisher
usage. Runtime never migrates or self-grants. Authenticated publisher and shared
network charges, state writes and command results share the transaction; full
quotas refuse admission without a partial write. Public/control authentication,
DB pools, execution slots and large-upload slots retain separate admission.
Actual bytes cannot exceed declared Content-Length before copying into retained
buffers. The schema helper is trusted validation machinery, not an arbitrary-code
worker sandbox.

| Acceptance ID | Ticket 05 contribution | Remaining integrated boundary |
| --- | --- | --- |
| A01 | Real administrator admission, approved discovery, stable endpoints and separate exact contract fetch | Work acceptance, asynchronous tracking/results and both deployment profiles |
| A02 | Unauthenticated/unapproved directory/publication denials; self-only requested status; private administrator review queue | Task/result ownership and all later protected operations |
| A17 | Role-scoped network HTTP/SDK/CLI, MFA administrator decisions, protected agent key references and safe errors | Goals/tasks/approvals, planner-context integration and live authority |
| A24 | Stored one-network bindings, unique agent principal, immutable owner mapping and forged cross-network/body/path denials | Live authority and full multi-owner deployment qualification |
| A40 | Canonical exact definitions, immutable natural keys/conflict denial, local schema validation and no exact-fetch substitution | Provider acceptance, in-flight contracts and controlled handler upgrades |
| A80 | Typed public requests/replies, bounded pages/cursors, command/revision/retry consistency, real native CLI and outage semantics | Delivery receipts, execution and cancellation semantics |

`tests/test_directory.py` covers fixed reference digests/copy isolation,
malformed/local schema rules, metadata/depth/wire bounds, public HTTP authentication
and ordinary/control saturation, status-response identity/freshness, encoded
exact fetch/large bodies and private CLI configuration. The six network
integration cases cover real requested enrollment; MFA admission/exact contracts;
forged bindings/unapproved visibility; concurrent enrollment/outage/restart;
native CLI/pagination/grant recovery; and per-authenticated-publisher quotas.

Final local commands (standard CPython 3.14.7, macOS arm64):

```sh
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/python tools/check.py
UV_CACHE_DIR=.runtime/uv-cache .venv/bin/uv build --no-build-isolation --offline
```

At `1e9bf5c` with final quota/ingress/deadline source, full pytest passes **116 tests**, **44
explicit opt-in skips** (61.63 s). Ruff formatting/lint, strict mypy (64 source
files), import boundaries, contract/OpenAPI/specification checks and frozen
wheel/source builds pass. Wheel inspection confirms the packaged schema equals
its authoritative source, migration inclusion and no private runtime/cache/key
artifacts in either distribution. Changed documentation links and diff whitespace
checks pass. The opt-in skips are not interpreted as Linux qualification.

At `3d43ec1`, [real Linux service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42216788103)
passes **12 tests, zero failures/errors/skips** (434.497 s), including the seven
existing service cases and five network enrollment/discovery/native CLI cases.
At final code/test candidate `c217544`, [full real service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294582)
passes **13 tests, zero failures/errors/skips** (624.497 s). This adds real
per-publisher 16-MiB payload exhaustion, independent publisher allowance, retained
retry and conservative control-counter exhaustion, plus concurrent endpoint
publication with exactly one revision commit. The [pre-fix quota regression](https://github.com/pedrodcp/mycelial-maf/actions/runs/42221466768)
accepted an eighteenth large publication and failed the expected-refusal assertion;
the same case now returns 429 with no partial publication.

[Real identity qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294585)
passes **31 tests**, zero failures/errors (191.422 s). Its 13 explicitly skipped
service/network cases run in the dedicated job above. [Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42222294584)
passes, including frozen builds, dependency audit and license/native inventories.
Final reviews confirm zero actionable Standards and Spec findings at `c217544`.
Only evidence/tracker documentation changes follow that qualified candidate.

Safe manifests retain provider SHA-256
`81fb7d085bf2475a9dcac29c85901b789b5921bafbf951cd15b489a26e2b4db3`,
service wheel SHA-256
`649d4d55c24b1521d6fed55fd8a551ef11cd597690575576e82f758d6c510761`
and seccomp SHA-256
`6416b47770785a41ac59073cdc77d9fe98517df2799dc83ef207e622de3053f6`.
Only public manifests and safe JUnit are uploaded; fixture profiles, credentials,
tokens, private keys and keyring databases remain private.

This is the stated slice of A01/A02/A17/A24/A40/A80. Inbox/outbox, physical disk
admission and remaining coordinator quotas are 06; writable live authority and
revocation are 07; peer acceptance/execution are 13/14; restricted workers are 15;
controlled execution upgrades are 31; supported rootless/native topology and
integrated release evidence remain 34 and later qualification tickets. The
compatibility harness uses the pinned binary libpq extra and host networking.
No deployment, worker execution or PR merge is performed by this ticket.

- 2026-11-06: Confirmed PR #6 merged into `develop` at `b6ec0330c0c90509eb5be5893f3ac16b94fd9d68`; ticket 06 may proceed under the approved dependency map.
