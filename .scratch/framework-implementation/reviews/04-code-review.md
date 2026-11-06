# Ticket 04 review

Fixed point: `9a2a061627a7729ffd15fd9625ed0a56754a0463` (`develop`, user-approved
before implementation). Diff: `git diff 9a2a061627a7729ffd15fd9625ed0a56754a0463...HEAD`.
Originating ticket: [04 — Start isolated, authenticated services](../issues/04-isolated-authenticated-services.md).

The implement skill requested TDD and final code review. The user approved
HTTP/SDK/CLI, explicit operator/PostgreSQL and Linux service-container seams.
Separate fresh-context Standards and Spec agents reviewed the change and fixes.
Standards sources include `AGENTS.md`, `CONTRIBUTING.md`, `docs/agents/`, the
build/identity guides, approved implementation/operations security requirements
and the code-review skill's judgment-call smell baseline. Vendored Moby policy
is unmodified upstream material, with source pin and license retained.

## Standards

Initial review found malformed command-ID types could escape as an exception;
validation now rejects non-string values with 400. Runtime readiness checked
`synchronous_commit` but omitted `fsync` and `full_page_writes`; all three are now
required and exercised against the actual database. A global connection cap could
starve control access; separate public/control pre-accept TLS capacity now reserves
control sockets. Cancelled HTTP calls could free admission while thread work
continued; eight execution permits now remain held until work actually ends.

Re-review found malformed Host/header failures escaped rate accounting, and a
required JWKS transport outage was returned as 401. Admission now runs before
validation; successful authentication alone refunds the attempt reservation.
A typed `IdentityUnavailable` propagates dependency faults as HTTP 503/CLI 7.
Regression tests reproduced the previous behavior before verifying each fix.

Final source re-review through `8fd3f6e` plus the changes committed as `696a856`
reports **zero remaining actionable Standards findings**. The agent independently
ran the eight service tests successfully. It also reviewed the safe handler log
path and DML-only issuer restart; CI qualification is separate evidence.

## Spec

Initial review independently identified control-capacity and durability problems,
requested an actual rollback/fault case and noted unusable multi-audience startup
configuration. The operator now rejects multiple audiences per issuer; transaction
faults roll back mutation/quota/result and retry exactly once. Two spawned
processes contend on one command ID; restart returns the same committed result.
Real saturation, unsafe schema/durability, independent-owner cluster, database
outage/restart and SDK/CLI outage cases exercise the approved seams.

The principal registry is runtime-immutable in this slice. A `FOR SHARE` read was
removed after real PostgreSQL denied it for a SELECT-only runtime role; granting
runtime UPDATE on authority records would weaken the intended boundary. Ticket 07
must establish atomic authority-change versus mutation fencing when writable
membership/authority operations are implemented. No business mutation route is
exposed prematurely.

Final source re-review through `8fd3f6e` plus `696a856` reports **zero remaining
actionable Spec findings within the approved scope**, including typed outages,
rate accounting, safe logs and the DML-only IdP role. The reviewer independently
ran **79 targeted tests, 2 deselected**; those two require loopback binds denied by
its sandbox. The parent's full run includes them with approved loopback access.

## Verification

Parent final frozen checks at `696a856`: **104 passed, 38 explicitly skipped**
locally (37.31 s). Skips are the opt-in Linux Keycloak/PostgreSQL/service suites;
they are not interpreted as passing integration evidence. Ruff formatting/lint,
strict mypy (52 source files), import guard and contract/OpenAPI/specification
checks pass. Frozen wheel/source builds and distribution inspection pass:
packaged migration present, private runtime/cache/secret paths absent.

At `6708122`, [Linux service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42202840403)
passes seven cases, including actual hardened containers, command races/rollback,
socket saturation with working control access, separate owner clusters and
unsafe durability/database recovery. At `696a856`, the [expanded final service run](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566615)
passes **7/7**, zero skips (218.391 s), additionally checking DML-only issuer
operation and stopped-service SDK/CLI semantics. The [real identity run](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566581)
passes **31/31** (seven service cases skipped only in that separate job).
[Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42204566610)
also passes. Exact commands, configuration and limitations are in the ticket
Answer and service guide; review alone does not establish qualification.

Standards: **0 remaining actionable findings**. Spec: **0 remaining actionable
findings** for ticket 04's slice. Full topology/rootless/C-driver image qualification,
restricted workers, live authority and integrated release gates remain pending.
