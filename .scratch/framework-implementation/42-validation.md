# Ticket 42 validation

The [transition matrix](42-revocation-matrix.md) gives the test boundaries.
The branch starts from `6e67946`, which contains ticket 41.

## Final results

| Check | Result |
| --- | --- |
| Native quality | Lock, format, lint, strict mypy, import boundaries and contracts pass. Pytest passes 524 cases and explicitly skips 789 in 179.22 seconds. |
| Linux compatibility | Five selected cases pass in 184.15 seconds. The cases cover agent observations, policy and limits, operator revocation, network membership and restore quarantine. |
| Source match | Runtime, test and tool files match the installed Linux source snapshot. |
| Git | `git diff --check` passes. |

## Baseline results

The red snapshot uses the ticket 41 agent authority, policy, approval and command
owners. It includes the new schema, journal registration and test fixture setup
so the tests reach the old owning behavior.

The first run stops in setup at the PostgreSQL 80% disk guard and two invalid
approval fields. The fixture now sends the approval ID and a UTC timestamp
with the required suffix. The VM removes 1.423 GB of unused Docker build cache.

The baseline retry fails as expected in both focused cases in 87.73 seconds.
The old membership receiver returns a processed receipt before publication.
The old limits command returns an active revision before publication.
An intermediate candidate passes both focused cases in 141.16 seconds.

The next cohort takes 176.14 seconds. Both capture tests, the existing operator
test, and the disk-loss drill pass. The older network membership test fails.
The same assertion fails on the ticket 41 image in 9.08 seconds.
The selected fixture now grants the deletion scope for ticket 41's first-bound
reason, event and acknowledgement records.

The next cohort takes 181.41 seconds. It passes four cases, including the
corrected legacy fixture. The interrupted-peer case records the local gap
and retains the original intent. Its reader rejects the peer entity in its
signed record page. The final reader check accepts agent-owned observations
of peer memberships.

## Native commands

Run on macOS ARM64 with CPython 3.14.7 and uv 0.13.7.
Allow loopback for the native network fixtures.

```sh
export UV_CACHE_DIR="$PWD/.runtime/uv-cache"
.venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
PYTEST_ADDOPTS='--tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/mycelial-ticket42-native-final.xml' .venv/bin/python tools/check.py
git diff --check
```

## Linux commands

Use the existing Ubuntu ARM64 compatibility VM with four CPUs and 6 GiB RAM.
Use CPython 3.14.7, uv 0.13.7, Docker, and the locked compatibility image inputs.
The isolated PostgreSQL fixtures use 512 MiB. The custodian and source have
distinct UIDs, keys and storage.
The installed Linux wheel SHA-256 is
`70cee9623bc1a527477fbd70badae5c0b46682e309997cf186e61a834b1a00bd`.

Export the full tracked tree and ticket files into an isolated guest directory.
Use these commands in that directory after sourcing the installed toolchain.

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
uv sync --quiet --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket42-compat:local"))'
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_SERVICE_IMAGE=mycelial-ticket42-compat:local
export MYCELIAL_RECOVERY_AUTHORITY_INTEGRATION=1 MYCELIAL_RECOVERY_REVOCATION_INTEGRATION=1
export MYCELIAL_RECOVERY_MEMBERSHIP_INTEGRATION=1 MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1
export MYCELIAL_AGE_BINARY="$HOME/mycelial-qualification/tools/age-v1.3.2-linux-arm64/bin/age"
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider \
  --junitxml=/tmp/mycelial-ticket42-linux-final.xml \
  tests/integration/test_recovery_authority_observations_postgres.py \
  tests/integration/test_recovery_policy_authority_postgres.py \
  tests/integration/test_recovery_revocation_postgres.py \
  tests/integration/test_recovery_membership_postgres.py::test_membership_suspension_has_independent_evidence_before_acknowledgement \
  tests/integration/test_restore_disk_loss.py
```

## Review

### Standards

Positive transitions use ordinary storage. Only agents get the new write
grants. Background reconciliation uses one custody deadline. The final
hold update preserves the first finite deadline through later joins.

### Spec

The signed terminal authenticates the actual completion. An event retains
its original reservation across a concurrent source change. A weaker
denial cannot release a stronger held floor.
Expired local holds retain the floor and record a proof gap. The recorded
gap leaves any already signed intent unresolved. Event-only holds can still
use their exact authenticated redelivery.

## Capture-enabled dependent checks

These checks use the same installed service image and independent custody.
The host uses the same CPython and uv versions as the first run.
The follow-up changes only tests, fixture code, and the validation record.

| Dependent use | Pending terminal | Published terminal |
| --- | --- | --- |
| Allocation claim | Claim returns `journal_capture_pending`. The allocation stays issued at revision 1. | The same binding claims the allocation at revision 2. |
| Outbound send | Dispatch returns `journal_capture_pending`. The queue stays pending with zero attempts. | Dispatch calls the transport once and records attempt 1. |
| Worker launch | The real scheduler's preparation returns `journal_capture_pending`. No job, launch claim or process starts. | The same task completes with one process start and one signed launch claim. |
| Recipient disclosure claim | The authenticated claim returns HTTP 503. The original grant remains available. | The same recipient claims once. An exact repeat keeps the original approval and disclosure clocks. |

Claim and send pass in one installed compatibility case in 101.45 seconds.
The send check observes calls to the transport adapter and uses a synthetic
receipt. The disclosure case passes in 66.28 seconds within the first combined
run. That run takes 148.67 seconds and stops the worker case during request
setup with HTTP 503.
Moving request and input setup before the fault still returns HTTP 503 in
80.71 seconds. A diagnostic run reports `journal_capacity_exceeded` in
83.23 seconds with the default 16 MiB journal.
The worker case passes in 118.64 seconds with the existing 64 MiB composite
fixture budget. The test and fixture files match the executed Linux snapshots.
[Ticket 41 capacity evidence](evidence/41/record-removal.md#custody-capacity-and-evidence-review)

### Native commands for the dependent checks

```sh
export UV_CACHE_DIR="$PWD/.runtime/uv-cache"
.venv/bin/python -m uv lock --check --offline
.venv/bin/python -m ruff format --check .
.venv/bin/python -m ruff check .
.venv/bin/python -m mypy
.venv/bin/python tools/check_imports.py
.venv/bin/python docs/contracts/v1/verify_spec.py
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider \
  tests/test_live_authority.py tests/test_approvals.py tests/test_policy.py \
  tests/test_service_fixture_cpus.py tests/test_identity_fixture_memory.py
git diff --check
git diff --exit-code f020f6a -- src deploy pyproject.toml uv.lock
```

The focused native cohort passes 31 cases in 1.83 seconds.
The configured strict mypy run checks `src`, `tests`, `tools` and `examples`.
An extra `mypy --strict .` invocation reports 13 errors in unchanged contract
scripts outside those paths. The contract verifier runs separately.

### Linux commands for the dependent checks

Use the prior Linux profile with two CPUs per agent fixture container.
The service image ID is
`sha256:869801e5394dba6572691f45cc90917f5482bb67ef064c47474a477d63be25db`.
Run in the isolated guest directory `src/ticket44-dependents` under the
qualification directory. Export the test and fixture sources to that directory
before each run.

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
uv sync --quiet --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
export MYCELIAL_FIXTURE_DATABASE_MIB=512 MYCELIAL_FIXTURE_AGENT_CPUS=2
export MYCELIAL_SERVICE_IMAGE=mycelial-ticket42-compat:local
export MYCELIAL_RECOVERY_AUTHORITY_INTEGRATION=1
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider \
  --junitxml=/tmp/mycelial-ticket44-claims-sends.xml \
  tests/integration/test_recovery_authority_observations_postgres.py
export MYCELIAL_RECOVERY_WORKER_LAUNCH_INTEGRATION=1
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider \
  --junitxml=/tmp/mycelial-ticket44-launch-disclosure.xml \
  tests/integration/test_recovery_worker_launch_postgres.py::test_pending_limits_publication_blocks_eligible_worker_launch \
  tests/integration/test_recovery_disclosure_authority_postgres.py
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider \
  --junitxml=/tmp/mycelial-ticket44-launch-retry.xml \
  tests/integration/test_recovery_worker_launch_postgres.py::test_pending_limits_publication_blocks_eligible_worker_launch
.venv/bin/python -m pytest -q --tb=short --no-showlocals -p no:cacheprovider \
  --junitxml=/tmp/mycelial-ticket44-launch-final.xml \
  tests/integration/test_recovery_worker_launch_postgres.py::test_pending_limits_publication_blocks_eligible_worker_launch
```

## Scope

The selected cases use the installed receiver, live permit, and owner command
seams. They exercise revocation and approval guards at those seams.
The dependent checks hold membership publication for claim and send.
They hold limits publication for worker preparation and disclosure.
The follow-up runs the affected native tests and three Linux cases.
The remaining opt-in suite, hosted Actions, topology, restricted workers,
workload, soak and release checks remain outside this run.
The restore check verifies read-only quarantine. Tickets 49 and 50 own
epoch linkage and fresh restored work.
