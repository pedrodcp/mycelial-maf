# 25: Use observations with provenance and freshness

Type: task
Status: ready-for-agent
Blocked by: 24
Milestone: M5
Execution: Implemented and independently reviewed on `codex/25-observation-provenance`; verified for feature PR creation into `develop`, without merging.
Updated: 2026-11-11

**What to build:** An owner can inspect persistent agent-scoped observations and use only evidence sufficiently fresh and unambiguous for the decision being made.

## Acceptance criteria

- [x] Store immutable typed provenance/source/context/time metadata separately from retained values behind the replaceable knowledge-store interface and owner access checks.
- [x] Apply the approved fact-type source-time freshness rules independently of retention; repeated receipt cannot make old evidence current.
- [x] Preserve conflicting observations and expose explicit precedence/resolution views only through approved source ordering or new trusted evidence.
- [x] Unresolved ambiguity or missing fresh evidence blocks dependent planning/policy decisions rather than selecting a convenient fact; recorded observations never replace authoritative external state.
- [x] Knowledge list/show interfaces use bounded pagination and cannot expose another agent data or credentials; expired/missing values remain explicit.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A15, A71. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M5: Knowledge and artifacts](../../framework/issues/06-knowledge-and-artifacts.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.

- 2026-11-11: GitHub confirms ticket 24 integrated via PR #25 at `e3f04c1`. Claimed ticket 25 at the user-authorised recommended seams: owner observation API/SDK/CLI and installed typed ingestion/decision adapters. Existing original-content authority and retention remain mandatory. Review base: `e3f04c1`; stop at PR creation.

## Answer

Implemented owner observation list/show through the existing authenticated API,
`KnowledgeClient` and `mycelial knowledge` commands. Owner/agent relationships
are rechecked on every read, and pagination is bounded and query-bound. Metadata
retains typed source/context/time/lineage independently of values held in the
existing original-content payload store; expired/missing content stays explicit.

Installed owner-approved fact schemas bind accepted sources, optional precedence
and freshness in one immutable definition digest. Ingestion is unavailable over
HTTP and requires current owner record/policy/artifact roles, established original
provenance and minimal-control retention consent. Untrusted schema values are
bounded and checked in the existing credential-free validation subprocess.
Peer reports remain claims; source time, not retransmission time, bounds eligible
freshness. Exact retries preserve original dates; changed bindings conflict.

Contradictions coexist. Only explicit source precedence or a newer checked
same-bucket supersession resolves the decision view. Missing replacement content
cannot resurrect superseded evidence, and missing selected content blocks rather
than silently selecting a convenient value. The installed transaction-scoped
`require_decision` interface blocks missing/stale/ambiguous evidence; the real
planning compatibility test demonstrates missing/conflicting observations prevent
plan activation and trusted correction permits planning. Observation values grant
no identity, disclosure, execution or authoritative external-state permission.

Operator migration `0020_observations` adds append-only metadata with explicit
least-privilege grants. Quota charging and insertion share the existing authority
lock/transaction. Duplicate races, retained-state reconstruction and forced SQL
rollback are covered. Source content registration is independently durable; a
rejected observation can leave that separately retained original content.

Native and Linux full quality each pass **227 tests / 325 explicit opt-in skips**.
Both independent review axes report zero findings. All **36 distinct real Linux component cases pass** (15 observation cases and
21 existing policy/disclosure regressions). Native/Linux installed source and
resources match across **131 entries**, and wheel hashes match. Exact results are
recorded in
[PR evidence](../25-pr.md), [qualification](../evidence/25/qualification.json),
[acceptance mapping](../evidence/25/acceptance-mapping.json),
[review](../reviews/25-code-review.md), and
[observations](../evidence/25/observations.md).

No hosted Actions were dispatched. Production domain adapters, artifact streaming,
requester validation, physical cleanup/backups, supported topologies, Linux
isolation, reference workloads, soak and release gates remain separate. This is
local component compatibility on the existing 4-CPU/6-GiB/32-GiB Ubuntu ARM64 VM.
The planning test explicitly activates a ten-second composite fixture window;
default two-second performance remains unqualified. Stop at PR creation into
`develop`, without merging.
