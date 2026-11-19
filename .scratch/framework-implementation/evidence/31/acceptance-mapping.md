# Ticket 31 acceptance evidence

Scope: ticket 31 as split on 2026-11-19. A restore keeps the whole authority
quarantined while any required evidence scope is incomplete (the design's V1 rule).
Complete source coverage, the baseline/epoch/definite-abort protocols, latest-state
replay, live reconciliation and enabling proven-safe operations belong to
[ticket 41](../../issues/41-complete-recovery-coverage.md).

This mapping is local Linux component evidence only. It does not establish whole
A55/A77/A82, reference-host RPO/RTO, supported topology, workload, soak or release
qualification. No hosted Actions were dispatched.

## Environment for the 2026-11-19 runs

Cloud Linux container, 4 CPUs, rootful Docker 29.10.0, CPython 3.14.7, uv 0.13.7,
Temurin 21.0.13+9 (`OpenJDK21U-jdk_x64_linux_hotspot_21.0.13_9.tar.gz`, SHA-256
`d7f5d5cf865a2902b70ff549b97586a7d3f234e016f041ab447ea740c7d66d1c`, matching the
published checksum), age v1.3.2 (`age-v1.3.2-linux-amd64.tar.gz`, SHA-256
`cbe24006683f8eb669266162894b9a522a1af52f2665fbc63a4bb032ed26ac10`; its sigsum
proof was not verified because no verifier is installed), pinned Keycloak 26.8.1
and PostgreSQL images from `docs/toolchain/images.lock.json`, and the
`mycelial-backup-compat:local` service image built by `tools.service_image`.
Runs that start agent services set `MYCELIAL_FIXTURE_AGENT_CPUS=2`; they do not
qualify single-CPU behaviour.

## Acceptance criteria

| Criterion | Implemented behaviour and public seam | Component evidence |
| --- | --- | --- |
| 1. Isolated restore; reject tampered, wrong-signer, expired or incompatible archives; independent signer registry | `mycelial backup restore --quarantine` imports into a fresh, separately provisioned database with dispatch and egress disabled. Signature against the external registry, ciphertext and content digests, expiry, authority and supported catalogue are checked; SQL commits only after the whole stream authenticates. | `tests/integration/test_restore_archive_rejection.py`: tampered ciphertext/manifest, wrong and unregistered signer key, re-signed expiry and unsupported catalogue, another authority and a registry inside archive storage are each refused with a fixed code; the shared target stays empty, status fails closed and the marker cannot be reused. Two racing restores: exactly one commits. 9 passed. |
| 2. Apply current deletion/revocation/fencing records; expire restored authority; revoke old sessions/coordinator claims | `restore_denials.apply_restore_denials` reads a fresh challenged, fully joined journal prefix (including checkpoint state removals joined to their one creation). `inspect_effective_restore` revokes worker sessions, clears coordinator holders, expires pending/granted approvals and restored allocation/disclosure lifetimes, shortens deletion bounds, disables revoked principals and applies narrowing membership changes. Spent state is preserved. | `tests/integration/test_restore_denials_postgres.py` (real identity revocation through custody, custody outage and resume, reader-only offline inspection, reader mutation denial): 1 passed. `tests/test_restore_effective.py`: 16 passed, one per projection and invariant. |
| 3. Missing ledgers or deletion history keep the whole authority quarantined; payload loss explicit; missing records never prove non-execution | Every report lists all eight scopes in `missingEvidenceScopes`, `payloadsUnavailable` is true and archived holds, claims and uncertain actions are never released. | `tests/integration/test_restore_disk_loss.py` (real source volume destruction, later intent survives, missing later usage not reused, excluded payload absent): 1 passed. The archive and denials modules also assert the quarantined report. |
| 4. No operation leaves quarantine while evidence is incomplete | `ready`, `dispatchAllowed` and `egressAllowed` are always false. The target has no `control`/`payload` schema, so the service's own `require_schema` startup gate refuses it; the reader role cannot mutate quarantine tables. | Final archive-rejection case asserts the schema gate refusal (SQLSTATE 42P01) and absent service schemas; disk-loss and denials tests assert reader mutation denial (42501). |
| 5. Disk-loss drill | Already ticked before the split. | `tests/integration/test_restore_disk_loss.py`: 1 passed (26.2 s) on this environment. |
| 6. Public surfaces with denial, race/fault and restart cases | Installed operator CLI and protected SDK. | Denials: archive module. Race: concurrent restores. Fault: custody stop during denial application returns `restore_journal_unavailable` and preserves prior evidence. Restart: fresh-process status/inspection and custody restart resume. |
| 7. Quality checks and records | — | See "Quality checks" below and the PR. |

## Checkpoint state removal (ticket 31 slice)

`worker_checkpoint_state_removed` is a commit-only journal record bound to the exact
original creation. It attests logical SQL removal only.
`tests/integration/test_recovery_worker_checkpoint_postgres.py`: 8 of 9 passed in the
full module run (22 min 50 s); the `checkpoint_lost_reply` failure was an
`unauthenticated` refusal during setup, before any checkpoint, and passed when rerun
alone (2 min 29 s).

## Quality checks

- `.venv/bin/python tools/check.py`: uv lock check, ruff format, ruff check, mypy
  (416 files), import and contract checks pass; pytest 266 passed, 613 explicit
  opt-in skips (153.5 s), at `f7ba0aa` plus the test type fix.
- Integration batch at `f7ba0aa`'s image: 14 modules, 64 passed, 1 skipped by
  design (`test_recovery_membership_postgres.py` invalid-history case requires the
  historical b9ac054 runtime image).
- Post-review batch: see the PR for the run against the `24749a7` image.
