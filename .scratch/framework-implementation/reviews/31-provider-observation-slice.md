# Ticket 31: provider acceptance observations

Status: primary and review regression pass; affected existing checks in progress.
Base: `dce2c22`, the validated owner-original file collection slice.

The existing authenticated provider SDK `AllocationStore.observe_acceptance`
changes acceptance state/revision, continuation and a held reservation. These
changes need independent capture before they can authorize capacity reuse;
releasing a slot never refunds the cumulative request unit.

## Baseline evidence

The installed real-network/custody tracer fails at its first feature assertion
(62.31s): the actual declined-observation SQL transaction is blocked at an
advisory gate, while independent custody contains no observation plan. This is
an implementation gap, not a fixture startup failure. The exact command is
`../evidence/31/run-allocation-observation-red-linux.sh`; raw log and XML are
retained as `31-allocation-observation-red.*`.

The frozen schema44 candidate passes the installed tracer (90.41s), including
source interruption before unlock, observed SQL rollback, same first observation
on retry, independent terminal before acknowledgement, reservation release without
refund, idempotent restart/retry and exact public restore-prefix verification.
Native Ruff/format/strict mypy pass 350 files; frozen catalogue compatibility
passes (one case, 2.41s). Exact command is
`../evidence/31/run-allocation-observation-green-linux.sh`.

## Review and remaining scope

Fresh independent Standards review found one P1: `PlanningStore._no_unknown_attempts`
reads `reservation_held` directly. `_outcomes` can use an unpublished negative
observation to release planner admission capacity before its terminal. This
violates terminal-before-dependent-use in the approved design/capture contract.
A public planner reproducer under real postcommit custody failure preceded the
narrow owning guard correction. No other hard breaches or optional smells were
reported. The actual reproducer fails at the public response (85.56s):
`abandon_step` returns `abandoned:true` while the observation terminal is null.

Fresh Spec review found zero actionable source defects in the bounded first
unchanged claimed-lineage slice, and identified missing postcommit custody-outage
and dependent denial/retry behavior evidence. The new tracer addresses that
validation gap as well as the concrete Standards finding.

The narrow correction introduces a shared local pending-goal query and a
conservative planner predicate. Abandonment, settlement and no-search releases
retain occupied capacity until independent publication. No RPC, profile read or
exception prevents required goal expiry/stopping from committing. Existing owner
and dispatch paths share the same storage lock as observation mutation/publication,
preventing a check-then-release race.

The frozen review candidate passes the expanded installed test (101.84s): actual
postcommit custody outage denies acknowledgement, public outstanding/claim/fresh
admission and public planner abandonment. The exact same observation publishes
after restart, then legitimate abandonment succeeds without refund or duplicate
charge. Public restore replay still verifies the exact complete signed prefix
while asserting empty coverage and absent baseline/state root. The planner setup
uses public `begin` plus bounded retained control fixtures with unavailable private
bodies; missing bodies never prove non-execution. Raw red/green output and scripts
are retained in `../evidence/31/`.

Focused independent Standards re-review closes P1 with zero new hard findings;
Spec re-review closes the validation limitation and reports zero new actionable
findings. Native Ruff/format/strict mypy pass 350 files and frozen catalogue
compatibility passes (one case, 1.73s). Two existing affected planner compatibility
cases remain running before this slice's commit.

Other allocation reconciliation, inherited accounting and broader source coverage
still need their own owning capture and qualified fresh-use checks. This partial
slice cannot enable restored work or satisfy whole ticket31.

## Continuation and live negative decisions

The continuation from `dce2c22` adds real configured-provider reconciliation for
the same unchanged captured root issuance/claim lineage. Callback authority stays
`peer:budget:claim`; requester/provider reconciliation instead requires
`peer:budget:allocate`, the addressed actor and live membership under each owning
lock after external I/O. Accepted-task lifecycle transitions remain explicitly
unsupported rather than releasing their reservations without capture.

The real provider commits a withdrawal through its authenticated message API.
The source then queries it over HTTPS with its separately configured peer keys.
The original installed red returns `accounting_observation_reconciliation_required`
(106.12s). The first green passes in 121.11s. Expanded owner-as-peer denial and
absent-provider checks preserve the held unit and create no observation evidence.
The existing callback crash/outage/planner barrier tracer and expanded live
withdrawal/restart tracer pass together (2 cases, 242.03s), retained as
`31-provider-observation-reconciliation.*`.

Fresh independent Standards and Spec reviewers inspected tracked and new source
and tests relative to `dce2c22`. Both found zero hard/actionable source defects.
Standards noted optional duplication of decision validation between captured and
legacy paths. Spec recommended distinct identity-denial and membership-change
during external I/O evidence. The identity denial is now included; no deterministic
membership-race coverage is claimed. No broad source coverage or baseline is granted.

The first attempted rebuilt green stopped during fixture setup because my source
archive included AppleDouble metadata files that Alembic treated as migrations.
Only verified AppleDouble sidecars were removed before reinstalling/rebuilding;
the setup error is retained separately as
`31-live-allocation-reconciliation-transfer-error.xml` and is not a behavior red.

The two affected existing planner compatibility cases also pass on the unchanged
candidate (279.44s), including actual requester dispatch and validation. The first
run's uncertain-request failure remains separately retained; its cause has not
been established, and no runtime correction or deterministic timing claim is made.
Native contract verification exposed pre-existing machine paths/whitespace in the
ticket30 evidence notes; only portable path spelling/formatting was corrected.

The original uncertain-request log/XML bytes are retained as `.log.gz` and
`.xml.gz`; their readable copies normalize trailing whitespace for repository
hygiene. Decompression reproduces the original captured artifacts.
