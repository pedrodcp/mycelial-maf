# Ticket 31: independently retained observed broker outcomes

Status: bounded source slice qualified through installed component cases and
independent review; full action coverage and ticket readiness remain pending.
Baseline: `5cc55ac`, approved-action schema46. This is a subsequent owning slice,
not a claim of full action coverage or whole-ticket completion.

## Public behavior tracer

Use the installed protected broker context compatibility seam, genuine registered
content, fresh authenticated live membership and real HTTPS destination. The
returned `ActionReceipt` records `outcome=succeeded`, `effectState=unknown`.
Independently read custody through the public SDK after acknowledgement and require
one exact `action_observed` terminal matching the actual receipt digest and clock.
Restart/exact retry must preserve the receipt and perform no second destination
effect. No private result, parameter, action key or credential belongs in custody.

The existing claim terminal proves a spent dispatch claim before sending. It
does not retain the subsequent source observation, and an HTTP response is never
authoritative evidence that a business effect happened or did not happen.

## Intended bounded source ordering

Reserve exact immutable action/claim identity and the proposed finite observed
outcome/effect/status before the owning receipt mutation. Bind the original
independently published claim; generate the actual receipt ID/observation clock
and optional result hash under the existing SQL lock. Like approval consumption,
these after-state observations belong in the full signed terminal, with only
fields unknowable before SQL excluded from the reservation digest.

The receipt, actual immutable relay and original spent claim must agree in one
SQL transaction. Outside SQL publish the exact terminal; successful receipt
acknowledgement and exact execution/resume retries require that barrier. A real
custody fault preserves unknown effects, spent claims and the original receipt.
Retry may publish control evidence after payload expiry, never repeat HTTPS or
refresh clocks/counters. Read-only inspection remains distinct from authority.

Start with the already captured claimed-action family; unclaimed policy denials,
disclosure outcomes and authoritative reconciliation are separate missing paths.
Never mark action coverage or enable restored work from this subset.

The actual behavior red reaches the intended assertion after successful real
HTTPS (`0` independent observed terminals, 95.14s, `31-action-outcome-red.xml`).
The pending schema47 implementation adds a separate phase-specific transaction
namespace, closed plan/terminal models and an immutable source-local observation
relay. Source claim evidence is revalidated (including consumed approval where
present), receipt/relay are atomic, and the terminal precedes acknowledgement.
Execution and explicit resume can publish that relay outside SQL and reauthenticate
before returning; neither path sends again. Historical legacy captured claims with
receipts but no observation relay are denied successful fresh acknowledgements,
while explicit read-only inspection remains available.

Native Ruff and strict mypy pass 363 files; frozen catalogue compatibility passes
one case in 1.85s (`31-v47-native-catalog.xml`). The first installed green passes one case in 95.70s
(`31-action-outcome-first-green.xml`). Real daemon loss after outcome SQL and process exit after durable outcome
terminal have fault cases prepared, with concurrent retries after actual parameter
expiry/cleanup. No fault pass is claimed yet. Fresh Standards/Spec reviewers are
reviewing this pending source. Standards finds zero actionable defects. The initial
Spec report also found none, but a focused follow-up confirms P2: legacy
observation preparation can return unenrolled before another producer enrolls,
and the final owning receipt transaction lacks the corresponding recheck.
The genuine corrected-boundary red reproduces an actual uncaptured receipt after
enrollment (78.99s, `31-action-outcome-enrollment-red.xml`). The correction rechecks
`require_action_profile` under the final receipt lock before any receipt/private
result mutation. Fresh independent Standards and Spec reviews of the corrected
source each find zero actionable defects. The corrected four-case cohort passes
(373.89s, `31-action-outcome-characterization.xml`), including the exact-boundary
enrollment case, both real faults with concurrent expired-parameter retries and
normal outcome acknowledgement. Approved-action compatibility passes one case
(87.13s, `31-outcome-approved-compatibility.xml`); affected legacy broker/approval
compatibility passes eleven cases (156.44s, `31-outcome-legacy-regressions.xml`).

Historical publication is handled by explicit execution/resume retries;
observation preparation snapshots and reserves only. A redundant historical
publisher call is removed before the enrollment-race tracer to make that
responsibility explicit and avoid an unnecessary first-path transaction.

The first relation-lock queue setup stalls because authenticated membership
observations precede the configured producer's enrollment; its bounded idle
transaction expires (`31-action-outcome-enrollment-sql-gate-setup.xml`). A first
HTTP/COMMIT probe gates at an earlier response-retention transaction; unfixed
source passes (79.50s), so `31-action-outcome-enrollment-early-commit-probe.xml`
is expressly not race evidence. Focused review identifies that timing error.

The corrected tracer wraps only real external I/O: `BrokerHttp.send`, public
`psycopg.Cursor.execute` and public `psycopg.Connection.commit`. They always run
actual HTTPS, SQL and COMMIT unchanged. After HTTPS, trace the actual enrollment
SELECT, then pause only after its transaction has committed. The legacy caller
has selected its unenrolled return and holds no SQL lock. A distinct configured
producer must actually commit enrollment before the legacy caller is released.
Spec follow-up confirms this corrected gate reaches the intended boundary.
It reproduces the source defect before the final-lock correction. Its earlier
passing probe is never counted as race validation.

The initial outcome fault cohort passes both cases (211.22s,
`31-action-outcome-faults.xml`). These use actual daemon loss after outcome SQL
and actual process exit after independent terminal, then concurrent retries after
real parameter expiry/removal. Original receipts, clocks, quotas and one business
effect are preserved. They precede the small preparation responsibility cleanup;
the corrected candidate passes its four-case affected cohort described above.

Before the next image build, inspection found 8.83 GB of reclaimable build cache
and root filesystem pressure near the fixture's 80% admission boundary. Pruning
only unused cache older than two hours (`docker builder prune --all --force
--filter until=2h`) reclaims 7.569 GB and leaves root at 54%. Existing images,
containers, volumes, journals and databases are preserved.

Whole-ticket completeness, live reconciliation, final drill and full qualification
remain pending. This source slice supplies no action coverage or restored grants.

## Candidate commands and limits

Use the existing local Linux VM (4 CPUs, 6 GiB RAM, 32 GiB disk), its TLS PostgreSQL
and real Keycloak/HTTPS harness, distinct source/custodian/reader UIDs and protected
volumes. From the existing toolchain environment and source checkout, install:

```sh
.venv/bin/uv sync --frozen --offline --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-backup-compat:local")'
bash .scratch/framework-implementation/evidence/31/run-action-outcome-characterization-linux.sh
MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local MYCELIAL_RECOVERY_APPROVED_ACTION_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_approved_action_postgres.py::test_owner_grant_consumption_and_claim_have_custody_before_effect -v --tb=short --no-showlocals --junitxml=/tmp/31-outcome-approved-compatibility.xml
bash .scratch/framework-implementation/evidence/31/run-action-legacy-regressions-linux.sh
```

The legacy runner's VM XML is copied under the outcome-specific filename above
so prior claim/schema46 results remain preserved. Native checks are `ruff check
.`, `ruff format --check .`, strict `mypy`, `python tools/check_imports.py`,
`python docs/contracts/v1/verify_spec.py`, and the frozen catalogue pytest case.
Native catalogue is unchanged by the final enrollment correction. Final static
checks also include the separately prepared next file-removal tracer; it is not
part of this slice's behavioral evidence or source commit. Full native/Linux
suites and whole-ticket drill/review remain for completion; no Actions dispatched.
This is local component evidence, with no reference-host sandbox, workload or
release qualification.
