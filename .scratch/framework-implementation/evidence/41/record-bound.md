# Command history first bounds, D12/D13 partial

Command results use stable first identities before their owning callback runs.
Exact retries retain the actual committed result identity, including legacy results.
The callback performs only local SQL. Publication runs after SQL commits.
Acknowledgement then checks the current principal and authenticated first bound.
Deferred source constraints require actual result admission and completion together.

The trusted safety lane still commits authenticated control changes during capture failure.
It suppresses new private acknowledgement bodies and sets a monotonic preallocated gap.
The gap refuses later fresh record admission and dependent private record use.
No caller body selects the safety lane.

Six installed Linux cases pass in 78.23 seconds.
They cover ordinary and safety source loss, concurrent exact retry, changed-body conflict,
SQL abort, interrupted publication, omitted profiles, custody outage, and full control quota.
The fault tests confirm that the control change commits exactly once.
Custody contains no private result values.
The initial installed probe detects an import cycle before any source mutation.
Local imports remove that cycle. The failed probe remains beside the corrected result.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_RECORD_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_record_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-record-command2.xml
```

Use the existing Ubuntu ARM64 compatibility VM, four CPUs and six GiB RAM.
Use CPython 3.14.7 and the locked offline installed image.
The actor exercises the actual CommandLedger callback boundary under runtime UID 10001.
The callback changes a bounded fixture control counter.
It does not qualify every production safety route.
Remaining D12/D13 owners and D16 still require implementation and review.
These results establish component behavior only. No hosted Actions run.

## Remaining history owners

The implementation now prepares disclosures, inbox, outbox, membership reasons/events, and work attempts.
Each owner commits exact body/completion SQL together and publishes before private acknowledgement or fresh use.
Coordinator handlers receive bounded preplanned outbox IDs through `outgoing`.
The handler runs once and performs only local SQL.
Unplanned captured outbox creation rolls back.
Network command reservations also charge the authenticated agent publisher.
The fixed aggregate catalogue permits two MiB for records with multiple independently bounded private values.
Individual wire input limits stay one MiB.

The user selects restrictive membership commit with a permanent gap during capture failure.
Only legal suspension/removal CAS operations use that path.
They store no new private reason, event, or acknowledgement.
Existing approval guards still apply to approved authority.
Safety result SQL uses a savepoint after the actual control callback.
Immediate first-bound validation inside that savepoint cannot roll back the mandatory control change.

The updated installed command cohort passes seven cases.
Delivery and membership pass eight cases in 114.93 seconds.
The later combined cohort passes 16 cases, including authenticated publisher quota.
The live requester reaches acceptance and records all five required peer-history kinds.
Its source-loss/retry cohort still needs a final corrected run.
No complete D12 verification claim is made yet.
Thirty native cases pass in 3.19 seconds. Strict types pass for 530 files.

The first delivery fixtures correctly reject an open signal schema and an invalid timestamp.
The requester fixture first rejects unprofiled goal setup in an enrolled source.
Goal setup now uses the actual source UID and protected service mounts.
A verified owned-volume loss sets a fixture marker for teardown only.
Docker then confirms an OOM exit when the SDK driver shares the service memory limit.
The SDK driver now runs separately with 512 MiB, one CPU, and only the source's read-only mounts.
The actual agent service keeps its configured fixture limit of 256 MiB.
A later retry assertion sees unrelated background fencing records.
It now compares the exact covered history and pins the full prefix after stopping source writers.
All failed probes remain adjacent to the corrected logs.

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_RECORD_BOUND_INTEGRATION=1 MYCELIAL_RECOVERY_HISTORY_BOUND_INTEGRATION=1 MYCELIAL_RECOVERY_MEMBERSHIP_HISTORY_INTEGRATION=1 MYCELIAL_RECOVERY_HISTORY_WORK_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_record_bound_postgres.py tests/integration/test_recovery_history_bound_postgres.py tests/integration/test_recovery_membership_history_postgres.py tests/integration/test_recovery_history_work_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-history-final.xml
.venv/bin/python -m pytest tests/test_first_bound_capture.py tests/test_restore_catalog_compatibility.py tests/test_delivery.py tests/test_backup_profile.py -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-history-bound-limits-native.xml
.venv/bin/ruff check src tests tools
.venv/bin/ruff format --check src tests tools
.venv/bin/mypy src tests tools
```

Independent D12 review remains pending. D13 and D16 remain unfinished.
