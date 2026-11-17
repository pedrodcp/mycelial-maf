# Ticket 31: combined owner approval and provider acceptance

Baseline: `3d590230b05d0fcfca91b1baf931c3be98554d49`; reviewed 2026-11-16.
This bounded slice extends provider-owned first acceptance to an actual
operation-specific owner approval. Ticket31 remains incomplete.

The real WorkClient/ApprovalClient tracer reached a valid, unexpired granted
approval while the request stayed pending (red96.59s). A separate signed plan
now binds the grant before-record hash/revision, effective original expiry,
policy identity, request/claim/terms/limit digests and first server task ID.
The original policy-allowed signed DTO fields and serialization stay unchanged.

Custody reserves outside source SQL. The owning second pass repeats existing
online claim/disclosure and final admission, reads the exact granted before-state,
and atomically consumes it with the accepted decision, task and immutable relay.
The signed terminal retains actual acceptance and consumption clocks and exact
after-record hashes. It requires both registered action and child scopes and
exact approval/task entities. Custody and restore reject cross-task grant reuse.
Historical publication uses the committed observation, without spending the grant
again, changing clocks or treating grant expiry as a new acceptance opportunity.
Schema51 adds a nullable unique grant FK for old/new relay compatibility and pins
it under the existing immutable trigger. The frozen source-only catalogue excludes
relays/enrollment; it adds no restored execution authority.

## Standards

Fresh-context read-only review found zero actionable documented-standard breaches
or baseline smells. It inspected shared-lock ordering, atomic mutation/relay,
exact scopes/entities, immutable constraints and old signed serialization.

## Spec

Fresh-context read-only review found zero actionable Spec/security defects or
scope creep. It inspected exact intent/terminal joins, before/after grant evidence,
cross-task duplicate exclusion, source publication guards and historical retry.
Both reviewers inspected source and assertions; runtime results are the parent
agent's installed compatibility evidence.

## Validation and remaining work

First installed real grant/acceptance/custodian-restart/replay test passed96.33s.
All four final installed normal/revocation/source-exit/actual-expiry/replay cases
pass406.13s. A preliminary run passed normal/revocation but rejected a fixture
grant timestamp before issuing the command (+00:00 instead of required Z); the
corrected helper uses canonical UTC and the actual grant-command response.
Affected legacy approval/policy-allowed acceptance/root reconciliation compatibility
passes3 cases298.45s, including the unchanged15s approval window. Schema51 disk
loss passes15.48s: control RPO1.605094s, read-only RTO8.535068s, actual source-volume
destruction, independent intent survival and fresh work disabled. Current native suite:239 passed/566 explicit integration skips,
176.73s (final source guard). Ruff, formatting, strict mypy383 files, imports, contract and frozen-lock
checks pass. Exact commands/configuration/results, preliminary failures and skipped checks are
retained in `../evidence/31/qualification.json` and
`../evidence/31/run-approved-acceptance-linux.sh`.

Coverage stays empty and baseline/state-root remain absent. Original approval
proposal/grant capture, broader provider lifecycle/session, child/delivery and
inherited accounting, complete scopes, fenced baseline and positive restored work
remain pending. No reference-host sandbox, workload, release or full-work recovery
qualification is claimed.
