# Network configuration first bound, D11

The network pins the immutable publisher/reference identity after actual original-owner claims.
Independent intent precedes copy SQL. Copy bytes and completion commit atomically.
Publication precedes acknowledgement, reads, and private backup export.
The copy retains its first clock and original bound across exact retries and concurrent commands.
Source bounds constrain the copy. Restrictive changes commit before capture or profile failures.

Seven installed Linux cases pass across four cohorts.
The source-loss case passes in 75.20 seconds.
Publication interruption and custody/SQL/quota faults pass two cases in 153.70 seconds.
Local expiry, concurrent retry, and private backup guards pass three cases in 194.30 seconds.
The owner-source deadline decrease passes in 69.23 seconds.
Native first-bound, catalogue, and backup profile checks pass 13 cases in 1.15 seconds.
Strict types pass for 520 files. Formatting and lint pass.

The fixture uses actual TLS PostgreSQL, OIDC enrollment, MFA approval, and owner HTTP claims.
The SDK actor uses runtime UID 10001 and a protected producer profile.
Custody uses separate keys and volumes.
Incoming publisher identity uses the existing registered-scope SDK seam.
This seam does not qualify production incoming OIDC transport.
The source-loss check destroys the owned source PostgreSQL volume and verifies its absence.
Custody retains only public identities, clocks, bounds, and digests.

The first reservation charges both global storage and the authenticated publisher.
A full publisher quota refuses capture despite available global storage.
Deferred schema 0067 constraints reject copy SQL without matching first completion.
Omitted profiles cannot switch an enrolled source to legacy admission.
The least-privilege backup adapter verifies protected receipt trust before reading OAuth keys.
Metadata-only expiry checks remain available during profile or custody failures.

## Commands and environment

Use the existing Ubuntu ARM64 VM with four CPUs and six GiB RAM.
Use CPython 3.14.7 and the frozen offline installed package.
No hosted Actions run. Fixture-only changes use the same service image.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_NETWORK_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_network_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-network-bound-first.xml -k first_clock
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_NETWORK_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_network_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-network-bound-faults.xml -k 'unpublished or outage'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_NETWORK_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_network_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-network-bound-extra.xml -k 'expiry or concurrent or backup'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_NETWORK_BOUND_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_network_bound_postgres.py -q -x --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-network-bound-owner-floor.xml -k owner_decrease
.venv/bin/python -m pytest tests/test_first_bound_capture.py tests/test_restore_catalog_compatibility.py tests/test_backup_profile.py -q -x -p no:cacheprovider --junitxml=/tmp/ticket41-network-bound-native.xml
.venv/bin/ruff check src tests tools
.venv/bin/ruff format --check src tests tools
.venv/bin/mypy src tests tools
```

These checks establish component behavior only.
They grant no epoch, scope, restored-work, workload, or release qualification.
D12, D13, and D16 remain unfinished. Both independent reviews report zero findings through `92660ab`.
