# Build and verification toolchain

Ticket: [01 — Lock the build and verification toolchain](../../.scratch/framework-implementation/issues/01-locked-build-and-toolchain.md).
Baseline: [Q6 runtime and packaging](../../.scratch/framework/implementation-and-operations.md).

## Install Python

Use the standard GIL build of CPython **3.14.11**, available as `python3.14`. The
pinned uv 0.13.7 does not list this version for download; uv 0.13.15 or later
does. If you do not have it, install it with a newer uv in its own environment:

```sh
cd "$HOME"
python3 -m venv "$HOME/.uv-tool"
"$HOME/.uv-tool/bin/python" -m pip install --upgrade pip uv
"$HOME/.uv-tool/bin/uv" python install 3.14.11
export PATH="$HOME/.local/bin:$PATH"
python3.14 --version
```

Run these steps outside this repository. Inside it, a newer uv stops, because
`pyproject.toml` requires uv 0.13.7. `python3` can be an older version, such as
the one that macOS supplies. uv puts `python3.14` in `~/.local/bin`; the `export`
line applies to the present shell only, so add it to your shell profile to keep it.

## Install and check

Bootstrap uv in a local
environment from its hash-pinned official PyPI artifacts, then install the frozen
runtime, build and development groups:

```sh
python3.14 -m venv .runtime/bootstrap
.runtime/bootstrap/bin/python -m pip install --index-url https://pypi.org/simple --require-hashes -r tools/bootstrap-requirements.txt
.runtime/bootstrap/bin/uv sync --frozen --all-groups --no-install-project --no-build
.runtime/bootstrap/bin/uv sync --frozen --all-groups --no-editable --no-build-isolation
.venv/bin/python tools/check.py
.venv/bin/uv build --no-build-isolation
.venv/bin/mycelial --version
```

In an existing clone, `python3 tools/setup_worktree.py` does the bootstrap and
both syncs for the current checkout or worktree. It reuses the main checkout's
bootstrap uv when present and reinstalls the package from this checkout's
source, so rerun it after editing package source. It also sets
`core.hooksPath` to `tools/hooks`, whose `pre-push` hook runs
`tools/check.py` before any push that sends commits. Pushes that only delete
branches skip it, and `git push --no-verify` bypasses it once; record why in
the pull request.

The project uses the single `mycelial-maf` distribution and `mycelial` package/CLI.
Build information and the [human authentication commands](human-login.md) are enabled.
The [private service foundation](services.md) enables service startup, explicit
operator migrations and authenticated owner diagnostics. The [network enrollment and directory guide](directory.md) documents the next
role-scoped SDK/CLI surface. The [delivery guide](delivery.md) covers scoped owner
events, durable receipts, disk monitoring and fenced inbox/outbox recovery. The [owner policy guide](policies.md) covers immutable definitions, explicit activation, strict TOML and fail-closed installed policy/limits guards. The [protected broker guide](broker.md) documents installed immutable operations and durable single-dispatch intent through the explicit compatibility seam. The [approval guide](approvals.md) covers explicit owner grants and atomic single-use consumption. The [root goal guide](goals.md) covers durable owner budgets and exact online request-unit claims. The [disclosure guide](disclosures.md) covers original ownership, explicit retention consent and online recipient claims. The [trusted-process worker guide](workers.md) covers explicit installed-handler activation, bounded local channels, durable progress/results and interrupted-job fencing. The [scheduling guide](scheduling.md) covers owner ordering, observed waiting credit, safe return reservations and capacity draining. The [cancellation guide](cancellation.md) documents owner/requester stop intent, fixed expiry and independent stopping/effect observations. The [recovery guide](recovery.md) documents explicit checkpoint continuation, external reconciliation and bounded new-request retries. The [delegation guide](delegation.md) covers accepted-task lineage, inherited limits, original-authority disclosure and uncertain descendant stopping. The [knowledge guide](knowledge.md) documents owner-private provenance inspection and installed typed observation decisions. The [artifact guide](artifacts.md) documents private bounded file storage and exact-action disclosure at the installed compatibility seam. The [upgrade guide](upgrades.md) covers dependency-manifest draining, settlement checks and exact replacement activation for controlled capability upgrades. The [schema migration guide](migrations.md) covers the locked database migration job. The [administrator recovery guide](administrator-recovery.md) covers the offline replacement of a lost network administrator. The [reference applications guide](reference-applications.md) documents the `profile.csv` and `checksum.bytes` reference logic and independent validators kept outside the framework core. The [two-host guide](two-hosts.md) lets two owners on two computers do one task over TLS. The [rented computer guide](rented-host.md) starts, stops and deletes a large test computer in AWS. The [load test guide](load-test.md) covers the test with 50 agents. Other application commands remain unavailable until their owning tickets land. Nothing is published
by these commands. Both a source archive and a wheel are built locally.

`uv.lock` records the exact runtime, optional C driver, build and development
dependencies, approved PyPI source, artifact SHA-256 hashes and environment
markers. The build backend is pinned in both the build requirements and the lock;
the first sync installs only locked dependency wheels. The second installs the
project noneditably with `--no-build-isolation`, using those installed, locked
build tools. This also avoids Hatchling's otherwise untracked editable-build
dependency. `require-build-hashes` denies accidental isolated source builds with
unhashed build requirements. A missing wheel/artifact or failed hash must fail
installation; do not loosen a range or use another index to work around it. The
bootstrap requirements contain the uv hashes from that lock. After editing
package source, repeat the second sync with `--reinstall-package mycelial-maf`
before running checks against the installed distribution.

Individual offline checks:

```sh
.venv/bin/uv lock --check --offline
.venv/bin/ruff format --check .
.venv/bin/ruff check .
.venv/bin/mypy
.venv/bin/python tools/check_imports.py
.venv/bin/python docs/contracts/v1/verify_spec.py
.venv/bin/python tools/check_tracker.py
.venv/bin/pytest -n auto
```

Unit tests run in parallel with pytest-xdist (`-n auto`); most of their time
is fresh-interpreter startup. `compile-bytecode` in `[tool.uv]` makes sync
precompile installed modules, which roughly halves that startup; it applies
on the next `uv sync`. Run opt-in integration modules without `-n`: each
module starts its own container stack (Keycloak alone is limited to 1 GiB), and
every stack rewrites the shared `build/identity-provider-manifest.json`.

Ruff and strict mypy cover `src/`, `tests/` and `tools/`. Existing contract
verifiers retain their original dynamic reference implementation and are executed
separately. Their schemas, OpenAPI and wire fixtures remain authoritative.
`verify_spec.py` reports the original specification handoff, whose frozen milestone
records remain unchanged; current implementation progress is in the separate
[implementation map](../../.scratch/framework-implementation/map.md).
`check_tracker.py` fails when a ticket's `Status:` line and its map row disagree,
or a `done` ticket lacks its `PR:` line, `## Answer`, settled criteria or done
blockers.

The quality workflow runs on Linux and macOS, pins external actions to commit
SHAs, grants only `contents: read`, disables persisted checkout credentials, and
does not receive deployment secrets. It runs frozen installation, the same
offline commands, builds, a dependency audit and a CycloneDX license inventory.
Failure to retrieve advisory data is a failed audit, not a clean result.

## Dependency and native-library evidence

[dependencies.json](dependencies.json) inventories every locked Python package,
its publisher-declared license and artifact hashes. Metadata is an inventory,
not a legal conclusion or permission to publish. Psycopg's LGPL and the MPL
packages remain visible. Use jsonschema's supported `format-nongpl` extra for
explicit format checkers; this avoids its optional GPL `rfc3987` dependency.
Offline fixtures exercise the selected format implementation.

The development group uses the approved **psycopg-binary 3.3.8** extra, which
bundles native libraries. The optional `c` extra locks **psycopg-c 3.3.8** for
Linux image builds using patched system libpq/OpenSSL. Installing the base package
alone requires system libpq and fails import when it is missing. Native C-image
builds and effective isolation belong to the service/execution tickets and their
deployment gates.

Observed local installation on 2026-11-05: CPython 3.14.7, GIL enabled, macOS
26.7.1 arm64; interpreter OpenSSL **3.6.4**; cryptography 50.0.2's bundled OpenSSL
**4.0.3**; psycopg binary libpq **18.6** (`pq.version() == 180006`). Client-library
version is distinct from the pinned PostgreSQL 17 server. Linux/macOS CI inventories
must be retained with their own builds; these local numbers do not describe them.

[images.lock.json](images.lock.json) records official immutable Linux amd64 and
arm64 manifests for Python 3.14.11 slim-bookworm, PostgreSQL 17.12 bookworm and
Keycloak 26.8.4 (updated on 2026-12-28). Digests were resolved from the official registries without running
the images. They pin the base/fixture artifacts; they do not establish image
execution, an OS-package security scan, a production runtime build, or Linux
isolation. Do not deploy from floating tags. No local container daemon was
available during this ticket's verification.

Regenerate audit/SBOM evidence from the frozen environment:

```sh
mkdir -p build
.venv/bin/uv export --quiet --frozen --all-groups --all-extras --no-emit-project --output-file build/locked-requirements.txt
.venv/bin/pip-audit --requirement build/locked-requirements.txt --require-hashes --disable-pip --format json --output build/dependency-audit.json
.venv/bin/cyclonedx-py environment .venv/bin/python --output-format JSON --output-reproducible --output-file build/dependency-sbom.json
```

The requirements audit respects platform markers. CI audits the Linux profile;
the local audit covers macOS. The SBOM covers packages actually installed on that
runner. The committed dependency inventory includes all locked platform variants
and the optional C driver; native libraries require their own deployment review.

## JOSE boundary and acceptance evidence

The [host process guide](host-processes.md) runs the real-service flows without
containers, for example on a Mac.

The [service identity compatibility guide](service-identity.md) describes ticket
02's real issuer/replay harness, required strict assertion provider, exact client
configuration, evidence commands and deferred application boundaries.

The exact lock selects **Authlib 1.9.5**, preferred over the originally permitted
1.9.4, plus **joserfc 1.8.0**. See the [prior advisory assessment](../../.scratch/framework/runtime-research.md)
and [maintainer advisory](https://github.com/authlib/authlib/security/advisories/GHSA-f7j6-p4qx-gq99).
The legacy-JOSE prohibition remains in force after the patch. An SDK import
installs a blocking import finder, rejects existing `authlib.jose` modules and
runs a guarded probe through the public import protocol. That probe waits for
an earlier in-flight module load using Python's normal module lock. Only the
finder's dedicated denial establishes safe startup; a returned module or other
import failure rejects startup. It cannot cancel legacy code already loading,
but startup cannot succeed alongside that completed import. Later ordinary and
dynamic imports are denied process-wide.
Every later entry point must import the framework before loading OAuth adapters.
Trusted code able to alter Python's import machinery is outside this guard's
boundary; this is dependency enforcement, not a Python sandbox.

`tools/check_imports.py` inspects source ASTs without executing them. It rejects
direct imports, `from authlib import jose`, root wildcard imports, and literal
dynamic imports (including common aliases). Computed module names are enforced
by the runtime guard. Unreadable, oversized, symlinked or unparseable source files
fail inspection without printing their content.

| Acceptance slice | Evidence | Remaining gates |
| --- | --- | --- |
| A81: legacy-JOSE prohibition and selected library compatibility | `tests/test_import_boundary.py`: prohibited direct/dynamic/prior imports; concurrent fresh processes and restart; permitted typed RS256 joserfc round trip and OAuth client/private-key imports | Real Keycloak DPoP, assertions, browser PKCE/MFA, replay store and role separation in 02/03 and subsequent tickets |
| A85: reproducible build and verification foundation | Frozen clean installation, hash lock/bootstrap, quality commands, contracts/OpenAPI, CLI build identity, unavailable service command, dependency/license inventory, advisory audit, pinned fixture images | Production native/image qualification and the remaining correctness, security, restore and workload gates |

These slices do not mark A81, A85, M0 or the private release as fully passed.
The local audit found no known Python dependency vulnerabilities in its checked
profile on 2026-11-05; advisory absence is not a claim of exploit-free software.

The [requester validation guide](validation.md) covers immutable result/check pins,
bounded attempts, independent outcomes, dependency eligibility and owner inspection.
