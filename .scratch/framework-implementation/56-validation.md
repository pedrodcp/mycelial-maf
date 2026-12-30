# Ticket 56 validation record

Received files reach a restricted Linux worker. The guide is
[restricted workers](../../docs/toolchain/restricted-workers.md#received-artifact-input).
The results are valid for the tested platform only. A worker shares the kernel of its host.

## Tested platforms

| Tests | Platform |
| --- | --- |
| Real restricted workers | The [restricted workers workflow](../../.github/workflows/restricted-workers.yml) on GitHub `ubuntu-24.04`: rootless Docker, cgroup v2, systemd driver, seccomp. Its evidence file records the versions |
| Trusted workers, real services | Linux x86-64 container, PostgreSQL 17.12, Keycloak 26.8.4 |
| Upload boundary | Linux x86-64, real mTLS, a stand-in for the engine |

All use Python 3.14.11.

## Commands and results

| Command (`python -m pytest`) and switch | Result |
| --- | --- |
| `tests/test_launcher_inputs.py tests/test_worker_artifact_input.py tests/test_launcher.py` | 33 passed |
| `tests/integration/test_worker_artifact_input_postgres.py`, `MYCELIAL_WORKER_INTEGRATION=1` | 8 passed, 547 s |
| Restricted workers workflow, run 52730854346 at `23b3a7a` | 78 passed, 2 failed |
| `tools/check.py` | 1479 passed, 1119 skipped (the skipped ones need real services) |

The two failed cases of the workflow were the two new cases with real services. They used one
directory name two times, so they stopped before the first launch. The setup now makes a
separate directory and handler version for each case. The checks of the pull request run the
complete workflow again; it is merged only when they pass.

## What the tests show

| Criterion | Test and observed effect |
| --- | --- |
| Bound to the certificate, job and generation | Another agent's certificate, an unknown certificate, another generation, another job, a wrong order and a missing file were refused. The correct job still worked after the refusals |
| Exact bytes | A wrong digest, a short file and a long file ended the complete staged job, at the agent and also at the launcher alone. No worker started |
| No path or URL | Extra names beside an artifact, unlisted references and changed upload paths were refused |
| Read-only, no new mount | A real worker had one mount, `/input`, read-only. It read 64 MiB (less 16 bytes) and 5 bytes with the correct digests, beside a 1.2 MB JSON input |
| A hostile worker | Write, truncate, change of mode or owner, delete, rename, create, symbolic link and hard link were refused. A path, a file name, another owner or another digest in a reference opened nothing. The files of another job were not visible |
| Budgets | With two times 64 MiB staged, the third job of the agent got `busy`; another agent could stage. Too little disk space gave `storage_pressure` |
| Removal | No bytes and no reservation stayed after success, each failed copy, a lost authority during an upload, a close during an upload, the deadline, a worker that ignored the stop signal, and a worker that used all its memory |
| Restart and abandoned uploads | An upload without a launch ended by itself. A new launcher removed uploads without a container, kept the files of a running container, and did not become ready before reconciliation |
| Complete path | A file that another owner disclosed went through the received-file store to a restricted worker, and the owner read the result. With changed stored bytes the task was `not_started` with `artifact_digest_mismatch` |

Acceptance: these are the restricted-worker parts of A52, A55 and A79. No complete acceptance ID
is claimed.

## Limits

- The launcher does not know the contract. It applies 64 MiB for each job; the agent applies a
  smaller `maxInputBytes` before it sends anything.
- The complete-path cases use the installed worker store in the test process. The received file
  comes through the test's transport, not through the peer HTTP routes.
- Bytes that a worker already read cannot be called back. A cancel stops the worker.
- When the engine cannot report that a container stopped, its files stay until the operator's
  reconciliation and the next launcher start.
