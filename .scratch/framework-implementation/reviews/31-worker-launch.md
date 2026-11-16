# Ticket 31: first worker launch/session/capacity claim

Baseline: `038e96b`; reviewed 2026-11-16. This slice captures initial
capability job/session issuance and the pending-to-running queue transfer before
worker execution. It does not complete ticket31 or any whole evidence scope.

The real owner-activated worker completed while independent launch evidence was
absent (red102.75s). The initial setup error70.95s omitted the fixture's required
candidate limit; it is retained separately, not counted as a behavior red.
First installed normal execution/custodian restart/restore replay passes123.02s.

The first typed plan pins server-generated job, attempt, session and result IDs,
exact task CAS, accepted terms/input/provenance/reference/handler digests, handler
and policy activation revisions, inherited limits and original input/work clocks.
The opaque channel token and its verifier never enter the journal. Custody keeps
one first launch per task and rejects reused first job/session identities.

Preparation repeats ordinary schema, installed handler, policy, peer/membership,
input, current authority, limits and capacity checks after external reservation.
Job/session creation, task mutation, exact queue transfer and bounded immutable
relay commit together. Independent terminal publication precedes returning opaque
channel authority. Context, launch, continuation/delegation and peer/owner task
reads authenticate exact signed publication. Mandatory session interruption runs
before pending publication. Historical retry reconstructs safe initial records
without creating credentials, jobs or execution, and stopping retains uncertainty.
Schema52 pins relay identities and grants only insert/read/terminal-column progress;
its source-only catalogue excludes the new progress from restored authority.

## Standards

The first source review found one P2 validation gap: inspecting custody only after
completion could not establish publication-before-execution. Added real SDK gates,
a marker written by the worker's first statement, live owner revocation, peer/owner
read denials and source exits on both sides of terminal publication. The installed live publication barrier passes twice: marker/results absent and
peer/owner reads503 before terminal, then exactly one execution after release.
The reviewer withdraws the P2 on that actual evidence.
No other actionable documented-standard or baseline-smell findings were reported.

## Spec

Fresh-context read-only review found zero actionable Spec/security defects. It
inspected exact original source CAS and authority rechecks, atomic queue/job/session
mutation, safe data, exact registered scopes/entities, signed pair/source joins and
historical publication without session/process recreation. A follow-up audit clears
the absence of an explicit acceptance terminal hash for this source-only family:
both launch passes already authenticate the accepted task at the owning boundary.
Independent acceptance lineage still needs resolution/validation before complete
session coverage or recovered launch can be enabled. Reviewers inspected
source and assertions; installed runtime results come from the parent run.

## Validation and remaining work

The preliminary expanded cohort passes normal/revocation/live-publication cases
but its next source-exit case meets acceptance-publication503 before activation:
the legacy polling helper assumed immediate availability. The new tracer now uses
the existing bounded publication-aware polling, without changing server clocks.
Final selected live-publication/before-terminal/after-terminal cases pass3/3
(2 already-covered cases deselected),434.04s. The five unique behaviors therefore
have passing evidence on the identical installed production image; the preliminary
failed attempt remains separately recorded. Native239 passes/571
explicit integration skips222.82s. Ruff/format/strict mypy388/imports/contracts/lock
checks pass. Affected legacy worker completion/result/restart, interruption/no-relaunch and
owner-approved provider acceptance compatibility pass3 cases312.07s. Schema52
disk loss passes18.48s: control RPO1.819613s, read-only RTO10.889691s, real source
volume destruction, independent intent survival and fresh work disabled.
Exact configuration, commands, failed attempts, final results and skipped checks
are retained in `../evidence/31/qualification.json` and
`../evidence/31/run-worker-launch-linux.sh`.

Captured checkpoint continuation and session replacement explicitly reject until
their own generation/CAS capture exists. Worker stop/revocation/outcome and other
roles, broader child/delivery/inherited accounting capture, complete scopes, fenced
baseline/latest-state replay and positive live reconciled restored work remain
pending. Coverage stays empty and baseline/state-root absent. No reference-host
sandbox, production OIDC, workload/release or full-work recovery bound is claimed.
