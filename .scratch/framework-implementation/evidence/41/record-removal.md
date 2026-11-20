# D16 SQL record removal

Date: 2026-11-20.

Current status: D1–D16 implementation and independent reviews are complete.
All 20 SQL primary cleanup kinds pass installed owner/source-loss checks.
Native quality passes 524 tests with 787 explicit opt-in skips.
Final native/Linux quality and actual quarantine-restore verification pass.

## Implemented boundary

The closed catalogue contains the 20 D16 primary SQL cleanup kinds.
Broker results share their broker-action removal.
Task metadata and captured input share their task-input removal.
Observations retain their separate existing lifecycle.
Checkpoint removal retains the unchanged R7 protocol.

Each new primary body reserves a typed removal intent before admission.
The intent joins its actual independently prior first-bound proposal.
First admission already pays the fixed source removal and publication bookkeeping.
The SQL cleanup functions contact no custody service and request no new quota for captured records.
Fixed owning triggers mark actual body deletion or redaction.
A deferred constraint requires immutable removal progress in that same transaction.
SQL rollback preserves the body, progress, and payload accounting together.

A bounded publisher joins the actual first terminals and the original removal intent.
The closed terminal records the actual local SQL removal clock and deadline.
Its byte count describes existing logical payload accounting.
It proves no disk-sector, remote-copy, scope-completeness, or latest-state erasure.
Control JSON redaction conservatively retains its previous control charge.

Missing prior capture remains a permanent preallocated gap.
Mandatory known-expiry cleanup still runs at the hard source control quota.
The publisher never reserves late intent for an already absent body.
Runtime publication excludes the separate event-operator producer.
The explicit event-operator publisher uses that operator's protected profile and UID.

Custody and restore join prior first intent, exact first terminal, authority,
stream, epoch, producer, immutable binding, and sequence order.
Restore shortens matching configuration bounds.
Other private SQL bodies remain absent and their facts stay deferred.
Restore creates no guessed owner selector, payload, quota refund, or work authority.

## Initial installed checks

The first schema72 inbox/outbox SDK smoke passes: 1 case, 15.43 seconds.
Guest evidence: `/tmp/ticket41-removal-smoke.log` and `.xml`.

The initial deletion cohort has three fixture failures in 29.36 seconds.
The shared unprofiled policy setup also contains two legacy command results.
A global history decrease correctly deletes those rows and records their missing-capture gap.
The initial test incorrectly expects no gap and only one existing command result.
The corrected fixture shortens only its target command's retained history ceiling.
It keeps the actual first collection clocks unchanged.

The corrected installed cohort passes: 3 cases, 45.78 seconds.
It covers ordinary and safety command results, full 128-MiB source control quota,
custody outage, interrupted publication, concurrent exact retry, SQL rollback,
actual database-volume destruction, and independent public restore replay.
Guest evidence: `/tmp/ticket41-removal-isolated.log` and `.xml`.

Commands run in `$HOME/mycelial-qualification/src/ticket41` after sourcing
`$HOME/mycelial-qualification/toolchain-env.sh`:

```sh
UV_CACHE_DIR="$HOME/mycelial-qualification/uv-cache" uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_record_removal_postgres.py -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-removal-isolated.xml
```

Native model and catalogue checks pass: 37 cases, 1.14 seconds.
Format, lint, and strict types pass through 545 checked files.
The full native suite, expanded actual-owner deletion cohort, and independent review remain pending.
These checks establish component behavior in the existing ARM64 Linux VM.
They do not establish Linux sandbox, workload, or release qualification.

## Expanded owner correction

Both independent reviewers report zero findings through `a4905c9`.
That follow-up checks actual body-binding time and the authority-derived folded input identity.
It also keeps poll storage failures inside the pending-proof error path.
Thirty-nine native capsule/catalogue checks pass in 1.09 seconds.
The first full native quality run passes 522 tests, with 785 explicit opt-in skips, in 165.16 seconds.

The expanded owner cohort exposes an existing validation-accounting error in copied cleanup SQL.
Validation prepays its mutable private record from fixed control quota.
Cleanup incorrectly refunds that record from the unrelated payload counter.
A direct installed red measures a change from 2,520 bytes to 1,231 bytes.
A combined expiry cohort also exhausts that counter and rolls back the whole cleanup transaction.

The correction erases the private validation row and records zero payload-byte refund.
It conservatively retains the existing fixed control charge.
The corrected direct case preserves both the unrelated payload counter and readable live input.
The first seven accounting/owner cases pass in the continuing expanded cohort.
The remaining network, membership, planning, requester, broker, and worker checks remain pending.

## Custody capacity and evidence review

The planner's isolated diagnostic reports `journal_capacity_exceeded`.
The default test custodian has a 16-MiB byte budget.
Each unresolved removal intent holds the existing 1,114,112-byte terminal reserve.
A worker diagnostic confirms 14 unresolved intents before another reservation fails.
Its inbox and work-request bodies remain unadmitted.
These resource refusals preserve pending first facts and return no successful acknowledgement.

The composite planner, worker, and requester fixtures explicitly provision 64 MiB.
Other fixtures retain their 16-MiB default.
Both independent reviewers confirm the configuration change.
The original production resource guards and terminal reservation calculation apply to every case.

Standards initially reports zero test findings.
Spec identifies missing whole-identity comparison and a missing delivery source-loss prefix comparison.
Commit `586bc93` checks every eligible primary identity exactly once in custody.
It also compares the complete inbox/outbox journal after actual source-volume destruction.
The separate event-operator publisher retains its own producer check.
Both reviewers confirm zero remaining or new findings after correction.

The final native quality suite passes 524 tests, with 787 explicit opt-in skips, in 180.15 seconds.
[Native log](final-native-quality.log.gz).
The stronger installed catalogue and final Linux quality checks remain in progress.

## Final command configuration

Native frozen installation and quality:

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/python tools/check.py
```

Linux commands run after sourcing `$HOME/mycelial-qualification/toolchain-env.sh`
in `$HOME/mycelial-qualification/src/ticket41`.
The strengthened catalogue selects these flags for its pytest process only:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local \
MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION=1 \
MYCELIAL_RECOVERY_FIRST_BOUND_INTEGRATION=1 \
MYCELIAL_RECOVERY_EVENT_BOUND_INTEGRATION=1 \
MYCELIAL_RECOVERY_HISTORY_BOUND_INTEGRATION=1 \
MYCELIAL_RECOVERY_PAYLOAD_BOUND_INTEGRATION=1 \
MYCELIAL_RECOVERY_PAYLOAD_PLANNING_INTEGRATION=1 \
MYCELIAL_RECOVERY_NETWORK_BOUND_INTEGRATION=1 \
MYCELIAL_RECOVERY_MEMBERSHIP_HISTORY_INTEGRATION=1 \
MYCELIAL_RECOVERY_PAYLOAD_BROKER_INTEGRATION=1 \
MYCELIAL_RECOVERY_PAYLOAD_WORKER_INTEGRATION=1 \
MYCELIAL_RECOVERY_HISTORY_WORK_INTEGRATION=1 \
MYCELIAL_RETENTION_INTEGRATION=1 \
.venv/bin/python -m pytest \
 tests/integration/test_recovery_configuration_bound_postgres.py::test_first_configuration_clock_and_completion_survive_actual_source_loss \
 tests/integration/test_recovery_event_bound_postgres.py::test_event_first_clock_and_private_hashes_survive_actual_source_loss \
 tests/integration/test_recovery_history_bound_postgres.py::test_inbox_outbox_actual_first_bounds_and_source_loss \
 'tests/integration/test_recovery_payload_bound_postgres.py::test_owner_payload_first_clock_concurrent_retry_and_source_loss[validation]' \
 'tests/integration/test_recovery_payload_bound_postgres.py::test_owner_payload_first_clock_concurrent_retry_and_source_loss[performance]' \
 tests/integration/test_recovery_network_bound_postgres.py::test_network_copy_first_clock_and_bounds_survive_actual_source_storage_loss \
 tests/integration/test_recovery_membership_history_postgres.py::test_membership_reason_and_event_first_facts_survive_source_loss \
 tests/integration/test_recovery_payload_planning_postgres.py \
 tests/integration/test_recovery_payload_broker_postgres.py \
 'tests/integration/test_recovery_payload_worker_postgres.py::test_real_worker_payloads_captured_parent_and_stopping_at_ordinary_quota[False-work_environment0]' \
 tests/integration/test_recovery_history_work_postgres.py::test_requester_original_decision_send_and_recipient_history_survive_source_loss \
 tests/integration/test_work_retention_postgres.py::test_registered_worker_input_reference_cannot_substitute_different_bytes \
 -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-removal-strong-final.xml
```

The first nine cases pass. The worker then exposes the obsolete one-page test reader.
The corrected remaining cases use:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local \
MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION=1 \
MYCELIAL_RECOVERY_PAYLOAD_WORKER_INTEGRATION=1 \
MYCELIAL_RECOVERY_HISTORY_WORK_INTEGRATION=1 \
MYCELIAL_RETENTION_INTEGRATION=1 \
.venv/bin/python -m pytest \
 'tests/integration/test_recovery_payload_worker_postgres.py::test_real_worker_payloads_captured_parent_and_stopping_at_ordinary_quota[False-work_environment0]' \
 tests/integration/test_recovery_history_work_postgres.py::test_requester_original_decision_send_and_recipient_history_survive_source_loss \
 tests/integration/test_work_retention_postgres.py::test_registered_worker_input_reference_cannot_substitute_different_bytes \
 -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-removal-live-complete.xml
```

Final fault/accounting/restore checks and the separate default Linux quality run:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local \
MYCELIAL_RECOVERY_RECORD_REMOVAL_INTEGRATION=1 \
MYCELIAL_RESTORE_INTEGRATION=1 \
.venv/bin/python -m pytest \
 tests/integration/test_recovery_record_removal_postgres.py \
 tests/integration/test_quarantine_restore_postgres.py::test_operator_restores_only_safe_control_into_readonly_quarantine \
 -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-final-boundaries.xml
UV_CACHE_DIR="$HOME/mycelial-qualification/uv-cache" .venv/bin/python tools/check.py
```

## Publication checkpoint

The final worker, requester, and original regression cohort passes three cases in 404.27 seconds.
Nine earlier strengthened owner cases pass before the worker exposes the obsolete one-page test snapshot.
The complete reader correction passes both review axes through `739c807`.
All 20 primary SQL kinds therefore have actual owning-SDK deletion and source-loss evidence.
The final five fault/accounting cases also pass in the six-case boundary run.
Its restore setup reports a missing `MYCELIAL_AGE_BINARY` setting before execution.
The existing VM has no age binary. The documented dependency is age v1.3.2.
The official release archive checksum is verified before local test provisioning.
The restore rerun and default Linux quality remain pending at this publication checkpoint.

## Final component result, 2026-11-20

D1–D16 are implemented and independently reviewed.
The final production correction is `a3f6d75`. Reviewed fixture corrections continue through `739c807`.
Nine strengthened owner cases pass in the retained catalogue report.
The remaining worker, requester, and original regression cases pass in 404.27 seconds.
Five fault/accounting cases pass in the retained boundary report.
The actual quarantine-restore case passes separately in 59.02 seconds.
Together these installed cases verify every D16 primary kind.
Native quality passes 524 tests with 787 explicit opt-in skips in 180.15 seconds.
Linux quality passes 524 tests with 787 explicit opt-in skips in 116.57 seconds.
Formatting, lint, strict types, import boundaries, contracts, and frozen dependencies pass.

- [Final live cases](record-removal-live-complete.xml).
- [Final fault cases](final-boundaries-initial.xml).
- [Corrected actual restore case](final-restore.xml).
- [Strengthened catalogue report](record-removal-strong-final.xml).
- [Native quality](final-native-quality.log.gz).
- [Linux quality](final-linux-quality.log.gz).

The catalogue report retains its one-page worker-test failure.
The corrected full-prefix worker case passes in the final live report.
All required selected cases therefore pass across the corrected runs.

The service image is `sha256:449e4f6f014f3293a9528f5f22fc60b3bbf0889dd29516256132a2141e8975de`.
The installed interpreter is CPython 3.14.7. Dependencies use the frozen lock and uv 0.13.7.
The existing Ubuntu ARM64 VM provides four CPUs, 6 GiB RAM, and a 32-GiB disk.
Composite custody fixtures explicitly select 64 MiB; other custody fixtures use 16 MiB.
The ordinary source control ceiling remains 124 MiB; its hard safety ceiling remains 128 MiB.
No hosted Actions run. No paid infrastructure is used.

These results establish component behavior.
They grant no complete A55/A77/A82 gate, deletion scope, qualified epoch, latest-state reconciliation, restored work, workload, or release qualification.
Tickets 49 and 50 retain reconciliation and restored-work re-enablement.

| Primary kinds | Actual owner evidence |
| --- | --- |
| `work_request`, `task_input`, `worker_result` | Installed worker, captured input ancestry, two input parts, source loss |
| `plan_body` | Exact activation retry and actual plan cleanup |
| `broker_action` with `broker_result` | Actual HTTPS effect, two captured parts, source loss |
| `work_attempt`, `disclosure_decision`, `disclosure_send`, `disclosure_offer` | Installed requester and provider with real OAuth peers |
| `membership_event`, `membership_reason` | Actual network membership SDK and source loss |
| `command_result`, `safety_result` | Full quota, custody outage, both publication interruption sides, concurrent retry, source loss |
| `validation`, `performance` | Actual owner SDK, strict first facts, expiry and source loss |
| `inbox`, `outbox` | Actual event processing/dispatch and complete source-loss prefix |
| `configuration_body`, `event_configuration`, `network_configuration` | Actual owner/operator/network APIs and source loss |

## Restore dependency and validation-copy corrections

The initial boundary report retains five passing fault/accounting cases and one restore setup error.
The restore rerun explicitly sets `MYCELIAL_AGE_BINARY`. It passes in 59.02 seconds.
The dependency is the documented [official age v1.3.2 release](https://github.com/FiloSottile/age/releases/tag/v1.3.2).
Its Linux ARM64 archive SHA-256 is `6b8dc4333c53a5a57c9e5834e3a48f92605d7154014cd07269ff3327db5d37f4`.
The archive is verified before either binary executes.
Only `age` and `age-keygen` are extracted into the existing VM tool directory.

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RESTORE_INTEGRATION=1 MYCELIAL_AGE_BINARY="$HOME/mycelial-qualification/tools/age-v1.3.2-linux-arm64/bin/age" .venv/bin/python -m pytest tests/integration/test_quarantine_restore_postgres.py::test_operator_restores_only_safe_control_into_readonly_quarantine -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-final-restore.xml
```

The first Linux quality copy omits reference examples and specification inputs.
The corrected exporter reads tracked working files through `git ls-files -z`.
It excludes untracked runtime files, caches, and AppleDouble sidecars.
An obsolete VM-only AppleDouble probe sidecar also causes a documentation decoding error.
Its exact file and AppleDouble magic are verified before removal.
Both independent reviews confirm the export correction.
The final full Linux quality run then passes in 116.57 seconds.
The earlier copy/setup failures remain archived without changing runtime guards.
