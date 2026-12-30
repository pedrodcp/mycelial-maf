# Ticket 37 validation record

These results show the tested effects at the tested limits. A worker shares the kernel of its
host. The tests do not show that a container stops every kernel attack.

## Tested platform

| Item | Tested value |
| --- | --- |
| Restricted workers | GitHub `ubuntu-24.04`, Ubuntu 24.04.5, Linux 7.0.0-1020-azure x86-64, systemd 255, 4 processors, 16 GB |
| Engine | Rootless Docker 29.10.2, cgroup v2, systemd driver, seccomp, no warnings |
| Service tests | Linux x86-64 container, real PostgreSQL 17.12 and Keycloak 26.8.4 |
| Python | 3.14.11 |

The [restricted workers workflow](../../.github/workflows/restricted-workers.yml) records the
platform in its evidence file. Other kernels, engines and processors are not tested here.

## Attacks from inside a restricted worker

`tests/integration/test_hostile_workers.py` starts real workers through the launcher's mTLS
interface. The worker then runs `tools/hostile_handler.py`.

| Attack | Observed effect |
| --- | --- |
| 23 privileged calls, for example mount, module load, `bpf`, `io_uring`, namespaces, raw sockets, root user | Each returned `EPERM` |
| Write to kernel settings, the worker's own limits, `/etc/passwd` or the handler file | Each open was refused |
| Cloud metadata addresses, the engine's gateway, private and public addresses, on three ports | None reached |
| Name lookup | No answer |
| Engine, container and system bus sockets; host sockets; the launcher on the host's loopback address | None visible or reached |
| Other processes, other jobs' input, secret settings | None visible |
| Memory | The kernel stopped the process; the peak stayed at or below 256 MiB |
| Processes | The kernel refused the next process below 64 |
| Disk | Full at 64 MiB for `/tmp` and 16 MiB for `/output`; one file stops at 16 MiB |
| Processor | Eight busy processes together used at most 1.15 processors |
| Open files | Refused at 128 |
| Unknown, ambiguous and unfinished channel frames | The job failed, with no action and no other launch |
| Image, command, script, mount, profile and privilege names beside a job | Refused. The same names inside the input did not change the container |

Two workers used all resources at the same time and ignored the stop signal. During this attack
a full readiness probe passed, an ordinary job completed, and each hostile worker stopped in
less than 12 seconds. A deadline also stopped such a worker.

Readiness failed in 15 cases, one for each restriction that the engine ignored. In these tests
the engine's own report was trusted, so only the probe inside the container could find the
problem. One case is a system call filter that permits everything.

## Hostile input

| Case | Test |
| --- | --- |
| 16 ambiguous or damaged messages to each operation that the fixture may use, through HTTPS with a correct sign-in; no record stored | `test_hostile_requests_postgres.py` |
| False instructions, a policy, a command and a path inside task content; no change to policy, approvals or permissions | `test_hostile_requests_postgres.py`, `test_reference_handlers.py` |
| Expensive patterns and branching schemas; stopped, and the next check works | `test_hostile_input.py` |
| Schemas that name a web address, a file, or an unknown dialect | `test_hostile_input.py` |
| Damaged CSV, image, archive and UTF-16 files | `test_reference_handlers.py`, `test_reference_apps.py` |
| Path traversal and symbolic links | `test_artifacts_postgres.py`, `test_received_artifacts_postgres.py`, `test_retention_files_postgres.py`, `test_restricted_workers.py` |
| Changed lineage or original owner | `test_disclosure_postgres.py`, `test_planning_postgres.py` |
| Stale, future, unverified and conflicting facts | `test_knowledge_postgres.py` |

The framework opens no archive format, so there is no archive extraction to attack.

One schema check runs at a time in each process. An expensive schema can therefore make another
check wait or return `rate_limited` for about two seconds. It cannot hold the place longer.

## Broker addresses and names

`test_hostile_input.py` and `test_broker.py`:

- 21 spellings of private, metadata and reserved addresses, a name and an empty value are
  refused, also when one other private address is approved.
- One private answer from the name server refuses the send, also beside a public answer. No
  connection starts and no credential is read.
- The connection uses the checked address. A changed second answer has no effect on the first
  send, and is refused on the next one.
- A redirect is not followed (`test_broker.py`).

Limit: some cloud systems give a private service a public address. The address check cannot
know this. The certificate check of the approved name still applies before any request byte.

## Storage and retention races

These tests existed before this ticket. They ran again with this change.

| Case | Test |
| --- | --- |
| Partial, short, long and changed uploads; quota | `test_artifacts_postgres.py`, `test_received_artifacts_postgres.py` |
| Disk full before and during a write | `test_artifacts_postgres.py` |
| Expiry and revocation of an open stream | `test_artifacts_postgres.py`, `test_received_artifacts_postgres.py` |
| Missing results and journals | `test_validation_postgres.py`, `test_broker_postgres.py`, `test_knowledge_postgres.py` |
| Cleanup failure, restart and policy change during an upload | `test_retention_files_postgres.py`, `test_retention_cleanup_postgres.py` |

Restart cases: `test_restricted_workers.py` (a restarted launcher never repeats a job),
`test_artifacts_postgres.py`, `test_broker_postgres.py`, `test_knowledge_postgres.py` and
`test_retention_files_postgres.py`.

The first workflow run had 70 passed and 2 failed. Both were mistakes in the new tests: one
reported a value in a form that the channel refuses, and one removed a user option that the
image also sets. The limits themselves did not change.

## Changes to the product

- The wire decoder now reads only UTF-8. It also read UTF-16 and UTF-32 before.
- The broker also refuses the old private IPv6 range `fec0::/10`.

## Commands and results

| Command | Result |
| --- | --- |
| Restricted workers workflow, run [52694831790](https://github.com/pedrodcp/mycelial-maf/actions/runs/52694831790), commit `0711bdd` | 72 passed, 0 failed, 0 skipped |
| `pytest tests/integration/test_hostile_requests_postgres.py` (real services as host processes) | 2 passed |
| The artifact, retention, knowledge, broker, disclosure and validation files above, without `test_received_artifacts_postgres.py` (host processes) | 89 passed, 1 skipped (it needs the restricted engine; the workflow above runs it) |
| `pytest tests/integration/test_received_artifacts_postgres.py` (containers) | 36 passed |
| `tools/check.py` | 1435 passed, 1082 skipped (they need real services or another user) |

## Acceptance

| IDs | Evidence of this ticket |
| --- | --- |
| A52, A79 | `test_hostile_workers.py`, `test_restricted_workers.py`, `test_hostile_input.py` |
| A53 | `test_hostile_input.py`, `test_hostile_requests_postgres.py`, `test_broker_postgres.py` |
| A71 | `test_knowledge_postgres.py`, `test_hostile_requests_postgres.py` |
| A72 | `test_artifacts_postgres.py`, `test_received_artifacts_postgres.py`, `test_hostile_requests_postgres.py` |
| A74 | `test_validation_postgres.py` |
| A19, A76, A77 | `test_retention_files_postgres.py`, `test_retention_cleanup_postgres.py`, `test_disclosure_postgres.py` |

This is one slice of each ID. The other tickets of each ID in the map keep their own evidence.
A77 also needs the backup and restore tickets; this ticket adds only the cleanup part.
