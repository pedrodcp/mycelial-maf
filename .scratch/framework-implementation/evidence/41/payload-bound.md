# D13 payload first bounds

Explicit owners now capture work requests, task metadata/input, worker results, plan bodies,
broker actions/results, validation, performance, and observations.
D12 already captures command/safety results. Checkpoints retain their existing R7 protocol.
Each owner prepares outside owning SQL and completes its exact private bytes atomically.
Signed publication precedes private acknowledgement, fresh use, and worker execution.

Task metadata and actual input use two fixed task_input keys.
Metadata and inline input preserve the first request clock.
Deferred input preserves its own first clock and inherits the metadata ceiling.
Current policy decreases use these clocks for reads and mandatory expiry.
The true task-parent subtype requires an explicit boolean and exact first-input proof references.
Custody, source SQL, and passive restore join the same committed input facts.
Historical false parents retain their old meaning.
Result export requires actual worker-result proof and matching bytes.

Optional result failure drops private bytes and preserves actual stopping/effect controls.
The original stop output digest still describes the supervisor observation.
Actual stop relays use the existing bounded safety reserve.
They preserve every existing stop-proof and session guard.

## Results and corrections

Eleven installed cases pass across final cohorts.
Six owner cases cover observations, validation, and performance through actual source SDKs.
They cover concurrent exact retry, SQL abort, custody failure, interrupted publication,
omitted profiles, and verified source-volume loss.
The broker case uses real membership/OAuth, HTTPS effects, actual result retention, retry, and source loss.
The planner case recovers an interrupted activation without another attempt and survives source loss.
The three live cases verify actual worker bytes, true task ancestry, ordinary quota stopping,
and metadata expiry through WorkStore.poll with custody paused.
The expiry fixture omits the optional worker scheduler to isolate the owning poll.

Installed red cases reproduce:

- Activation retry rejects an already committed active plan with 403 in 18.34 seconds.
- Deferred metadata uses a later request clock and retains pending capacity during expiry in 92.47 seconds.
- Optional result capture starves ordinary stop-relay headroom in 120.91 seconds.
- The true-parent path reaches schema0059's false-only SQL guard and returns storage_unavailable.

Commit 66ff1c2 corrects clocks, retry, metadata selection, and stop quota.
Schema0071 in 85a77d9 corrects the actual task-parent SQL owner.
Both independent reviews report zero findings through 85a77d9.

Eight final owner/broker/planner cases pass in the first corrected cohort.
That cohort stops at a test polling response that correctly reports pending publication.
After the test adds its existing bounded retry, the final SQL correction cohort passes three cases in 276.98 seconds.
An earlier owner/captured-worker cohort passes seven cases in 239.97 seconds.
Native project quality passes 499 tests with 782 explicit opt-in skips in 205.93 seconds before schema0071.
The affected native cohort passes 50 cases in 2.34 seconds.
Strict types pass for 539 files at schema0071.
Final whole-change validation remains pending with D16.

## Commands

Use CPython 3.14.7, frozen dependencies, and the existing four-CPU/six-GiB Ubuntu ARM64 VM.
No hosted Actions run. The source actors receive actual source credentials and protected producer profiles.
Source-loss checks remove only owned containers and verify the anonymous PostgreSQL volume is absent.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_PAYLOAD_BOUND_INTEGRATION=1 MYCELIAL_RECOVERY_PAYLOAD_BROKER_INTEGRATION=1 MYCELIAL_RECOVERY_PAYLOAD_PLANNING_INTEGRATION=1 MYCELIAL_RECOVERY_PAYLOAD_WORKER_INTEGRATION=1 MYCELIAL_RECOVERY_PAYLOAD_TASK_EXPIRY_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_payload_bound_postgres.py tests/integration/test_recovery_payload_broker_postgres.py tests/integration/test_recovery_payload_planning_postgres.py tests/integration/test_recovery_payload_worker_postgres.py tests/integration/test_recovery_payload_task_expiry_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-payload-review-green.xml
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_PAYLOAD_WORKER_INTEGRATION=1 MYCELIAL_RECOVERY_PAYLOAD_TASK_EXPIRY_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_payload_worker_postgres.py tests/integration/test_recovery_payload_task_expiry_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-payload-parent-green.xml
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/python tools/check.py
```

These checks establish component behavior. They establish no epoch/scope completeness,
restored-work permission, Linux sandbox qualification, workload result, or release qualification.
D16 remains unfinished.
