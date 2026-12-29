# Real services without containers

This mode is for trusted development on a Mac with an Apple processor, or on Linux. It
starts PostgreSQL, Keycloak and `mycelial serve` as normal programs of your user.

It proves the functions of the trusted-process flows. It does **not** prove isolation,
resource limits, the service image or the restricted worker. Linux containers prove those.

## Limits

- An Intel Mac is not supported. `cryptography` 50.0.2, which `uv.lock` pins, has no
  ready-made package for it, and the frozen installation refuses to compile one.
- Recovery custody needs containers, because its producer and its store have separate
  users. A test that needs custody does not run in this mode.
- PostgreSQL refuses to start as `root`. Use a normal user.
- The service's children stay when a test kills the service, as on a real computer.

## Get the programs

Use the same versions as the containers. Check each file before you unpack it.

| Program | Source | SHA-256 |
| --- | --- | --- |
| PostgreSQL 17.12, Apple processor | `io.zonky.test.postgres:embedded-postgres-binaries-darwin-arm64v8:17.12.0` on Maven Central | `31fcf0b329fa909e050c1bc615bdb0fd6180add1043c2612f5acd5a086449c0b` |
| PostgreSQL 17.12, Linux x86-64 | `io.zonky.test.postgres:embedded-postgres-binaries-linux-amd64:17.12.0` on Maven Central | `7a8951dc117490f2d4161600836c8b1055306aff86e0a472aad55457651e5cbd` |
| Keycloak 26.8.4 | `keycloak-26.8.4.tar.gz`, release 26.8.4 on GitHub | `2668ac3b86df262d3ee1356ab90610606d2648ef7f0cce7b718d62be52e9f9cd` |

The PostgreSQL files come from the zonky project, not from the PostgreSQL project. Use
them for tests only. Temurin 21.0.13+9 (`javac` and `jar`) must be on `PATH`.

The [workflow](../../.github/workflows/macos-processes.yml) has the exact commands.

## Run the flows

```sh
export MYCELIAL_FIXTURE_PROCESSES=1
export MYCELIAL_FIXTURE_POSTGRES=<unpacked PostgreSQL directory>
export MYCELIAL_FIXTURE_KEYCLOAK=<unpacked Keycloak directory>
export MYCELIAL_SERVICE_IMAGE=none
MYCELIAL_WORKER_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_workers_postgres.py --tb=short --no-showlocals
```

Install the package again after each source change: the service uses the installed
package, not the files in `src/`.

The person's sign-in test (`MYCELIAL_NATIVE_CREDENTIALS_INTEGRATION=1`) writes to the
default keychain. On your own Mac, first make a temporary keychain and set it as default.
