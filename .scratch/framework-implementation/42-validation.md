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

## Scope

The selected cases use the installed receiver, live permit, and owner command
seams. They exercise revocation and approval guards at those seams. Separate
end-to-end claim, send, launch and disclosure profiles remain unqualified.
The opt-in suite beyond this cohort, hosted Actions, topology, restricted
workers, workload, soak and release checks remain outside this run.
The restore check verifies read-only quarantine. Tickets 49 and 50 own
epoch linkage and fresh restored work.
