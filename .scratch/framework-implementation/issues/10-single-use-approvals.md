# 10: Grant and consume single-use approvals

Type: task
Status: ready-for-agent
Blocked by: 09
Milestone: M2
Execution: Completed in PR #11 with independent review and full local/Linux qualification.
Updated: 2026-11-07

**What to build:** An authorised owner can review, grant or revoke one operation approval and observe its single-use consumption together with the protected action record.

## Acceptance criteria

- [x] Approval review and grant/revoke operations bind exact task/context, action, recipient, canonical parameters/data, policy identity and expiry; commands never silently grant approval.
- [x] Only a current policy approval path can be satisfied; an approval cannot override denial or become recurring permission.
- [x] Consume approval and durable action intent atomically with one dispatch claim; concurrent consumers cannot both act and duplicate submission returns ledger state.
- [x] Changed content/recipient/policy, revocation or expiry blocks fresh dispatch including after queueing; crashes and uncertain dispatch do not refund or reuse consumed authority.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A08, A18, A30, A66, A80. This ticket contributes its stated slice of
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

- 2026-11-07: Claimed after ticket 09 merged in [PR #10](https://github.com/pedrodcp/mycelial-maf/pull/10) as `bdf35d10e01112c172faee40a0cbc51ceb84dae9`. Use the approved owner HTTP/SDK/CLI and explicit real broker compatibility seams. Owner commands record grants/revocation; a separate exact broker dispatch step consumes a grant with its durable claim. No production worker action API is enabled before ticket 14. Validation stays local, with results in PR descriptions and `[skip ci]` commits.

- 2026-11-07: User requested stopping after this issue is completed and merged into `develop`. Do not claim ticket 11 or later in this run.


## Answer

Implemented exact pending/granted/consumed/revoked/expired approval records,
private owner HTTP review and explicit CAS commands, bounded SDK pagination and
MFA-backed CLI management. A grant never launches work. Installed broker resume
checks current authority and atomically consumes one exact grant with its durable
claim; duplicates return retained evidence, and failed/uncertain dispatch cannot
refund authority. Bindings include full task context, owner/agent/action,
canonical destination/parameter/data digests, current policy epoch and original
authority end. Raw operation data remains in broker payload storage.

Migration `0007_approvals` and explicit runtime grants require a coordinated
operator upgrade; runtime cannot perform DDL. Lifecycle capacity is reserved at
proposal time and owner revocation uses the bounded safety reserve. Stored owner
role/scope is checked after lock acquisition, including a real queued-revocation
regression. See the [operations guide](../../../docs/toolchain/approvals.md).

Both [independent review axes](../reviews/10-code-review.md) report zero residual
findings at `fd8eeaa49f21906987e377de8909de927b8b1a76`. The Standards finding
exposed missing effective approval-lifetime enforcement. Four real regressions
failed before correction; consumption and pre-I/O checks now clamp from the
original grant instant using current local/inherited `approvalSeconds` and pass
that deadline to transport. The real MFA/CLI setup was corrected without weakening
identity verification. One initial owner-CAS HTTP 400 did not recur in later
expanded runs; no unrelated fix is claimed for it.

Full frozen local checks pass **141 tests**, with **120 explicit Linux-only skips**
in 82.56s. Formatting, Ruff, strict mypy (102 files), imports and authoritative
contracts/OpenAPI/specification pass. Frozen wheel/source builds and inspection
confirm packaged contracts/reference limits/v0007 and absence of private runtime
or key artifacts. The refreshed frozen Linux dependency audit is clean.

The exact-source Linux approval suite passes **22 cases** (1 public SDK and
21 real owner/DB/HTTPS cases; 124.34s). Broker
regression adds 22 (5 public/17 real; 105.18s), policy
14 (82.34s), authority 13 (224.27s),
delivery 11 (137.12s), services/directory 13
(380.04s), and identity/MFA/native credentials 31
(146.20s). All **120 unique real Linux integrations** pass;
126 Linux passes include six public tests. The identity-only suite skips 89
cases already exercised separately. Each suite uses a fresh private Secret
Service store on the existing local Ubuntu 24.04.5 aarch64 4-CPU/6-GiB VM,
frozen CPython 3.14.7/uv 0.13.7 and pinned PostgreSQL/Keycloak/service images.

| Acceptance slice | Behavioral evidence |
| --- | --- |
| A08 | Exact body/path conflicts, foreign task isolation, pending/granted context expiry and effective lifetime at claim/pre-I/O. |
| A18 | Current policy denial cannot be overridden; owner role/scope and queued withdrawal remain mandatory. |
| A30 | Only a current require-approval path is satisfied; separate explicit grant/resume and late policy withdrawal. |
| A66 | Concurrent consumers, atomic fault rollback, late expiry/revocation, lost response and fresh broker retain spent authority. |
| A80 | Strict SDK record/revision validation, bounded list/CAS/dedup, real MFA/native-session CLI and reserved revocation. |

The [safe qualification summary](../evidence/10/qualification.json),
[local validation](../evidence/10/local-validation.json),
[case mapping](../evidence/10/acceptance-mapping.json) and [PR evidence](../10-pr.md)
retain commands/results and artifact hashes. No hosted Actions were used;
source/evidence/squash commits use `[skip ci]`. This is the authorized component
compatibility slice, not production worker authentication, original-data sharing,
task admission, workload/soak/rootless deployment or whole release qualification.
Tickets 38/39 still await reference hardware and 40 remains blocked.

- 2026-11-07: Implementation and qualification completed in
  [PR #11](https://github.com/pedrodcp/mycelial-maf/pull/11), targeting `develop`.
  Stop this implementation run after the merge as requested; ticket 11 and later
  remain unclaimed.
