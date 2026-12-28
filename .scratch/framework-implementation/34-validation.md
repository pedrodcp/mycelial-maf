# Ticket 34 validation record

## Restricted workers on Linux x86-64

The [restricted workers workflow](../../.github/workflows/restricted-workers.yml) ran on a
standard GitHub `ubuntu-24.04` machine on 2026-12-28, at commit `8b7daa5`.

| Item | Tested value |
| --- | --- |
| System | Ubuntu 24.04.5, Linux 7.0.0-1018-aws x86-64, systemd 255 |
| Machine | 4 processors, 16 GB of memory |
| Engine | Rootless Docker 29.10.2, cgroup v2, systemd driver, seccomp, no warnings |
| Python | 3.14.11 |
| Services | PostgreSQL 17.12 and Keycloak 26.8.4, from `docs/toolchain/images.lock.json` |

`test_restricted_workers.py` and `test_restricted_workers_postgres.py`: 39 passed, none
skipped, in 225 seconds. The second file is the owner flow through the public API with real
PostgreSQL and Keycloak.

The first full run had 38 passed and 1 failed. The stop test asked for a stop one second
after the call. On this machine the worker had not started yet, so the launcher correctly
closed the launch and reported `not_started`. The test now counts from the worker's start.

This contributes to the restricted part of criterion 1 and to criterion 4. It does not
measure capacity.

## Open parts

| Part | Where it can run |
| --- | --- |
| Trusted-process flows on macOS with real PostgreSQL and Keycloak | A GitHub Intel Mac machine is a candidate. GitHub's Apple processor machines have no nested virtualization, so they cannot run Docker. The identity fixture accepts only Linux now. |
| Separate owner issuers, databases and artifact volumes on one host | A GitHub Linux machine |
| Two-host TLS integration | Two computers that reach each other |
| Every API, SDK and command line operation | A GitHub Linux machine |
| Bootstrap, migration, draining, backup, restore and degraded states | A GitHub Linux machine |
