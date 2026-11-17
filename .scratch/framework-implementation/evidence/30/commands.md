# Ticket 30 reproducible validation commands

Final source candidate: `4a59687f7f35fb48552cd25fbceec48f3d32e26a`.
Results and phase-specific candidates are recorded in `qualification.json` and
`acceptance-mapping.md`. These commands reproduce the recorded runner scripts and image construction.

## Native frozen quality and wheel

Run from a managed checkout's repository root. The shared Git directory locates
the original populated cache without recording a machine-specific checkout path:

```sh
backup_validation_common_git_dir=$(git rev-parse --path-format=absolute --git-common-dir)
bash .scratch/framework-implementation/evidence/30/run-maintenance-quality-native.sh "${backup_validation_common_git_dir%/.git}/.runtime/uv-cache"
```

The first argument is the existing populated frozen offline cache. The runner sets
`UV_CACHE_DIR` to that argument and executes exactly:

```sh
export PYTEST_ADDOPTS='--tb=short --no-showlocals --junitxml=/private/tmp/30-maintenance-native.xml'
.venv/bin/python -m uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
.venv/bin/python tools/check.py
.venv/bin/python -m uv build --wheel --no-build-isolation --offline --out-dir /private/tmp/30-maintenance-native-dist
.venv/bin/python .scratch/framework-implementation/evidence/19/runtime-manifest.py
```

The script's redirects preserve separate install, quality, build and manifest
outputs under `/private/tmp/30-maintenance-native-*` plus the JUnit path above.
Copied final evidence is `30-maintenance-native.{log,xml}`,
`30-maintenance-native-install.log`, `30-maintenance-native-build.log` and
`30-maintenance-native-manifest.json`.

## Linux frozen package and compatibility image

Run inside the existing Lima `mycelial-qualification` VM:

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/retention"
uv sync --frozen --all-groups --no-editable --no-build-isolation --reinstall-package mycelial-maf --offline
```

Image construction used `tools.service_image.prepare_image`:

```sh
.venv/bin/python -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-backup-compat:local")'
```

This helper exports the locked requirements, downloads hash-verified wheels and
builds with Docker `--network=none`, the pinned Python 3.14.7 base and an isolated
wheel-only context. Downloads need the configured package source/cache; calling
this command is distinct from the frozen offline package install. It is a
compatibility image, not production native-driver/rootless qualification.

## Linux final quality and components

From that Linux checkout:

```sh
bash .scratch/framework-implementation/evidence/30/run-maintenance-quality-linux.sh
bash .scratch/framework-implementation/evidence/30/run-final-maintenance-components-linux.sh
```

The quality runner invokes `.venv/bin/python tools/check.py`, builds the wheel with
`uv build --wheel --no-build-isolation --offline --out-dir /tmp/30-maintenance-linux-dist`,
and runs `.scratch/framework-implementation/evidence/19/runtime-manifest.py`.
It writes `/tmp/30-maintenance-linux.{log,xml}`, the build log and manifest.

The affected-component runner selects exactly the two files below through the
existing SQL-diagnostic pytest wrapper:

```sh
.venv/bin/python .scratch/framework-implementation/evidence/29/sql-diagnostic.py tests/integration/test_backup_configuration_verification_postgres.py tests/integration/test_network_backup_export_postgres.py -v -s --tb=short --no-showlocals --junitxml=/tmp/30-final-maintenance-components.xml
```

The runner's full environment and DBus/keyring setup are authoritative. It sets
`DOCKER_CONTEXT=default`, `MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local`,
`MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2`, `PYTHONUNBUFFERED=1` and explicit
opt-in flags for backup export, creation, configuration verification, jobs,
configuration claims/receiver/retention, directory, work, worker and delegation.
It creates an isolated `XDG_DATA_HOME` and unlocks a synthetic keyring under
`dbus-run-session`; no production credential values enter evidence. Output is
`/tmp/30-final-maintenance-components.{log,xml}`. Final result: **11 passed, 724.316s**, no skips.

## Phase-specific reproduction

| Phase | Existing runner | Scope / preserved result |
| --- | --- | --- |
| Baseline broad components, candidate `3131934` | `run-final-components-linux.sh` | 60 passes, 1710.899s. Run only against the indicated coherent source/image; not a 60-case final-candidate result. |
| Local/source known-expiry maintenance, candidate `a8df868` | `run-known-expiry-maintenance-green-linux.sh` | 9 passes, 463.329s, after 4 genuine absent/unsynchronised policy failures. |
| Final receiver/local/source maintenance, candidate `4a59687` | `run-final-maintenance-components-linux.sh` | 11 passed, 724.316s, no skips. |
| Durable approval/network identity | `run-durable-approval-green-linux.sh` | Historical 6 passes, 184.099s. |
| Original-owner shortening/body-erasure archive cleanup | `run-network-owner-expiry-green-linux.sh` | Historical 1 pass, 79.41s, superseding its genuine cleanup red. |

The scripts live beside this document. Original failed outputs remain preserved;
`validation-path-note.md` discloses one overwritten baseline stdout and separately
retained original XML/retry outputs. Do not add repeated cohort counts as unique
coverage. The final ordinary quality suites intentionally skip opt-in integrations;
those skips are not failures or evidence that the integrations ran.

## Toolchain and qualification scope

- Maintained age v1.3.2 was provisioned from independently SHA/Sigsum-verified release
  artifacts. Linux path: `/tmp/mycelial-age-1.3.2`, sibling `/tmp/age-keygen`.
  Native path: `/private/tmp/mycelial-backup-toolchain/darwin-arm64/age/age`, sibling
  `age-keygen`. `docs/toolchain/backups.md` records custody/provisioning behavior.
- Tests exercise synthetic protected signing/recipient keys, real local PostgreSQL,
  actual OIDC actors and durable approvals, filesystem/process behavior, streaming
  age encryption and independent decryption. Test-injected clock/OS faults stay at
  approved system boundaries.
- VM profile: 4 CPU / 6 GiB RAM / 32 GiB disk. This is local component compatibility
  evidence. Hourly service/timer syntax validation used an explicit executable-path
  substitution and installed no service/account.
- No GitHub Actions dispatch, paid infrastructure, production key deployment,
  measured reference-host one-hour objective, restore/recovery drill, workload,
  isolation, soak or release qualification is claimed. Whole A77/A82 remain pending.
