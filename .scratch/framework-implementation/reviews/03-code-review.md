# Ticket 03 review

Fixed point: `898ad980b1248c5da38b8a9faf9f515495c9a13e` (`develop`, approved
by the user before implementation). Diff: `git diff 898ad980b1248c5da38b8a9faf9f515495c9a13e...HEAD`.

The implement skill requested TDD and a code review. User approved public
login/session SDK/CLI and real Keycloak compatibility-harness test seams. Separate
fresh-context Standards and Spec agents reviewed the feature and subsequent fixes.

## Standards

Initial review found a callback parsing defect: percent-decoded non-ASCII state
reached `hmac.compare_digest`, raising an uncaught `TypeError`. Both the loopback
adapter and SDK now validate decoded ASCII state first. Regressions reproduce the
original SDK failure and verify malformed loopback requests do not prevent a
subsequent matching callback from reaching token exchange.

The reviewer also identified duplicated credential-record serialization as a
judgment-call smell. A focused `_save` method now owns the common write shape.

Re-review at `794debf` plus the refresh/logout race addition reports **zero
remaining actionable Standards findings**. Standards sources: `AGENTS.md`,
`CONTRIBUTING.md`, `docs/agents/`, toolchain guide and the approved specification's
security requirements. The agent independently ran 22 tests; its socket-bound
case was denied by its own sandbox. The parent ran that case with loopback access.

## Spec

Initial review independently found the Unicode-state defect and noted that native
storage outages and real issuer qualification were not yet covered by passing
evidence. Native backend read/write/delete failure cases now exercise public
`HumanLogin.refresh`; assertions verify no dispatch when storage cannot be read
or cleared and no resumption after a failed post-rotation native write. A race
between refresh and logout accepts either serial order and verifies the final
session is absent. Real Linux qualification includes Secret Service and concurrent
refresh in restarted interpreter processes.

Re-review at `794debf` plus the fault/race cases reports **zero remaining
substantiated Spec code findings**, with no identified scope creep. Application
authorization, live membership and release qualification remain explicitly deferred.
Passing real issuer/native evidence is still required; see the ticket's final
Answer for exact run results rather than treating test presence as qualification.

## Final re-review

Both independent agents reviewed `a4d024a` and reported **zero remaining
actionable Standards findings** and **zero remaining substantiated Spec findings**.
They additionally reviewed the maintained subject/authentication-time mappers and
SSO-before-revocation test sequence against pinned Keycloak source. The refresh
validator follows OIDC Core 12.2: initial nonce mandatory; refreshed nonce optional
but exact when present; original authentication time retained and checked.

The parent reran the complete frozen verification and distribution builds after
the refresh change: **96 passed, 31 explicitly skipped** locally; Ruff, strict
mypy (32 source files), legacy import guard, contract/OpenAPI/spec checks, wheel
and source archive pass. The independent Standards agent ran 29 human-login cases
successfully; its one socket-bound test remained sandbox-restricted. The parent
full suite includes that test with loopback access.

At `a4d024a`, [real Linux qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42195066351)
passes **31/31**, zero skips, including 8 new human-management and 23 existing
service/replay cases. Pinned Keycloak/PostgreSQL, protected Secret Service,
restart/concurrent refresh, MFA/SSO/refresh/logout and receiver denials pass.
[Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42195066343)
also passes. Exact configuration, commands and limitations are in the ticket.

Standards: **0 remaining findings**. Spec: **0 remaining findings** within this
ticket's slice. Later application, authority and release gates remain pending.
