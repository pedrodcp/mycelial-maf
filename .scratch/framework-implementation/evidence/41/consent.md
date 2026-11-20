# D14/D15 consent capture evidence

Date: 2026-11-20. Base: `50c20e7`.
Schema: `0060_recovery_consent`. Archive catalogue: `control-v60`.
The archive excludes source-local consent publication progress and gap markers.
The restore reader explicitly accepts the new paired catalogue and retains earlier catalogue support.

## Behaviour

The public owner SDK captures one exact consent CAS.
Independent intent precedes the owning SQL mutation.
The source commits the owner decision and immutable relay atomically.
A verified terminal precedes acknowledgement and use of a grant.
The record contains content identifiers, digests, revisions, and booleans only.

An authenticated withdrawal still applies during a custody outage or profile loss.
The source retains an irreversible gap and returns a typed fault.
Late publication explicitly records `observed_denial`.
It never claims prior independent capture.
A preallocated health row preserves the restriction when relay storage cannot grow.
The owner-visible retention state retains pending capture.
The separate publisher processes at most 64 rows per call.
Source relays have a 4096-operation bound and explicit control-storage charges.

SQL triggers prevent missing relays from granting consent after enrollment.
Runtime grants permit only receipt progress and irreversible gap updates.
The read guard verifies signatures and exact transaction bindings.
Inline and file-only enrollment both prevent profile-removal bypass.
Existing legacy sources retain their original CAS behaviour before enrollment.
Neither source completeness nor restored work is enabled.
Passive projection counts these terminals as deferred.

## Red and green evidence

The pre-consent installed implementation changes consent successfully but emits no independent consent record.
The installed source-loss case therefore fails at `len(transitions) == 1`: zero records, 11.08 seconds.
See [red](consent-capture-red.xml).

The first capsule-model run fails because the new model does not yet exist.
The model checks then pass with invalid fields, revisions, coercion, and retrospective grants rejected.
See [model red](consent-model-red.xml) and [model green](consent-model-green.xml).
The other installed security cases are written after the implementation.
They are not individually observed red.

The first image run fails on copied macOS metadata sidecars during migration discovery.
The clean exporter excludes those files. Only copied sidecars in the isolated VM source are removed.
See [metadata failure](consent-metadata-failure.xml).
The next run exposes a migration syntax error: SQLSTATE `42601`, position 3731.
The correction parenthesizes the CASE expression in its PL/pgSQL condition.
See [migration failure](consent-migration-failure.xml).
The next cohort passes eight cases in 111.55 seconds.
The final file-only enrollment case extends the cohort to nine passing cases in 118.28 seconds.
See [first pass](consent-linux-first-pass.xml) and [final pass](consent-linux.xml).

## Installed Linux cases

- Normal CAS, exact retry, private-content exclusion, and verified source-volume destruction.
  Independent restore reading retains the signed transition after database loss.
- Interrupted terminal publication. An unpublished grant remains unusable.
  Retrying that grant never overwrites a later owner withdrawal.
- Forged local terminal. The read guard refuses it; independent custody remains unchanged.
- Custody outage. Grants refuse. Local withdrawal applies and later publishes only an observation.
- Non-owner identity, profile removal, and direct runtime SQL bypass.
- File-only enrollment with profile removal.
- Concurrent exact duplicates and concurrent conflicting owner decisions.
- Actual source termination during blocked pre-commit SQL. Retry retains the first independent intent.

## Configuration and commands

Existing local Ubuntu ARM64 compatibility VM: four CPUs, 6 GiB RAM, 32 GiB disk.
CPython 3.14.7, uv 0.13.7, rootful Docker, TLS PostgreSQL from the pinned fixture image.
Distinct source, custodian, and reader UIDs protect independent custody.
The fixture supplies registered compatibility identities, not production OIDC tokens.
The test destroys only its own verified anonymous database volume.
These checks establish component behaviour only.

Host export and copy:

```sh
python3 .scratch/framework-implementation/evidence/41/export-source.py
limactl copy /tmp/mycelial-ticket41-current.tar.gz mycelial-qualification:/tmp/mycelial-ticket41-current.tar.gz
```

Inside `limactl shell mycelial-qualification -- bash -lc`:

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/ticket41"
tar -xzf /tmp/mycelial-ticket41-current.tar.gz
uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_CONSENT_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_consent_postgres.py -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-consent-final.xml
```

Native quality, before the final file-only guard: exit zero.
Lock, formatting, lint, mypy, imports, and contracts pass.
Pytest: 463 passed, 691 explicit opt-in skips, 168.30 seconds.
See [native quality](consent-native-quality.xml).

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
UV_CACHE_DIR="$PWD/.runtime/uv-cache" PYTEST_ADDOPTS='--tb=short --no-showlocals -p no:cacheprovider --junitxml=.scratch/framework-implementation/evidence/41/consent-native-quality.xml' .venv/bin/python tools/check.py
```

After the final guard, formatting and strict mypy pass across 494 files.
The final affected native cohort passes 19 tests in 8.38 seconds.
See [affected native checks](consent-final-native-affected.xml).
One SQL formatting line is split after the image build; its SQL tokens remain identical.

```sh
.venv/bin/ruff format --check .
.venv/bin/ruff check .
.venv/bin/mypy
.venv/bin/python -m pytest tests/test_consent_capture.py tests/test_disclosure.py tests/test_restore_catalog_compatibility.py tests/test_task_derivation_capture.py -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=.scratch/framework-implementation/evidence/41/consent-final-native-affected.xml
git diff --check
```

Hosted Actions, production OIDC, restricted sandbox, topology, workload, soak, and release gates are not run.
The broader affected Linux cohort remains scheduled with the remaining ticket 41 implementation.
## Review correction: withdrawal at capacity

Both independent reviews identify one P1 defect in commit `5614e1a`.
Healthy custody plus source quota exhaustion bypasses the preallocated denial path.
The owner receives `rate_limited`, and the source transaction leaves consent active.
The correction routes restrictive quota failures through the existing denial path.
Grants still refuse at capacity.

Two installed cases reproduce the defect before correction: 2 failed, 15.38 seconds.
One case populates 4096 disposable source relays through the operator role.
The other sets the disposable source's logical control usage to its 128 MiB limit.
Independent custody remains available in both cases.
The tests assert local withdrawal and the retained gap.
These synthetic source progress rows provide no recovery qualification evidence.

After correction, the full installed consent cohort passes 11 cases in 130.29 seconds.
See [quota red](consent-quota-red.xml) and [quota green](consent-quota-green.xml).

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RECOVERY_CONSENT_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_recovery_consent_postgres.py -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-consent-quota-green.xml
```

Correction review verification is next.
