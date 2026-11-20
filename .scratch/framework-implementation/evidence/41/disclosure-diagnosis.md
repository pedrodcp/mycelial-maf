# Disclosure setup diagnosis

Date: 2026-11-20.
Candidate before correction: `96dadddab5072d9cc87c8996684a98261a3be2d4`.
Historical comparison: `a875c8a17e1c4c68146e8d7cb79ed02d8fcf1257`.

## Finding

The disclosure preflight performs a decision read and a claim sequentially.
Both requests share one five-second authority window.
A slow source exhausts that window and returns `temporarily_unavailable`.
The last passing parent revision has the same failure under the same CPU pressure.
This establishes a pre-existing latency sensitivity rather than a D6-specific functional failure.

The original WSL2 XML contains no request timings or underlying service fault.
Its exact host condition remains unproved.
The current Linux diagnostic reproduces its public fault at the same disclosure setup boundary.

The correction reconstructs the exact request from the offer and validates its digest before the claim.
The authoritative claim checks current permission and returns the current decision.
The recipient validates that returned decision before it releases a receipt.
Verification still reads the current decision online.
The five-second window, absolute deadline, bounded fan-out, and authenticated endpoint selection remain enforced.

## Feedback loops

The original installed integration test passes before the correction on the current VM: 1 passed, 94.85 seconds.
A repeat stops at an unrelated capability-publication setup fault: `forbidden`, 60.65 seconds.
A smaller disclosure-only test completes 16 identical offers successfully.
Its successful request durations range from 1.584 to 2.115 seconds.

The controlled diagnostic changes only its disposable original source's CPU quota.
The normal source quota is one CPU. The diagnostic quota is 0.25 CPU.
The diagnostic restores the original quota before it finishes.
It reuses the exact offer and verifies the same receipt after restoration.

| Revision | Normal request | Constrained request | Restored request |
| --- | --- | --- | --- |
| Candidate before correction | 1.725 / 1.763 s, accepted | 5.081 s, `temporarily_unavailable` | 1.727 s, accepted |
| Historical parent | 1.749 / 1.965 s, accepted | 5.087 s, `temporarily_unavailable` | 1.851 s, accepted |

Warm-token requests still fail under the controlled pressure.
Token acquisition alone therefore does not explain the failure.

The native regression test uses four independent authorities with 2.6-second response latency.
Before correction, it fails with the same `temporarily_unavailable` fault: 1 failed, 6.46 seconds.
After correction, the complete disclosure unit module passes: 4 passed, 8.08 seconds.
This loop uses the real recipient, authenticated clients, transport deadlines, and response validation.
Only the remote endpoints use synthetic responses.

```sh
UV_CACHE_DIR="$PWD/.runtime/uv-cache" .venv/bin/uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -m pytest 'tests/test_disclosure.py::test_recipient_checks_multiple_originals_within_one_freshness_window[2.6]' -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=.scratch/framework-implementation/evidence/41/disclosure-latency-red.xml
.venv/bin/python -m pytest tests/test_disclosure.py -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=.scratch/framework-implementation/evidence/41/disclosure-latency-green.xml
```

## Installed Linux verification

The existing Ubuntu ARM64 VM has four CPUs, 6 GiB RAM, and a 32 GiB disk.
It uses CPython 3.14.7, uv 0.13.7, and the frozen dependency lock.
Images use `tools.service_image.prepare_image` and separate tags for each revision.
The parent uses a separate source directory and frozen installation.

```sh
source "$HOME/mycelial-qualification/toolchain-env.sh"
cd "$HOME/mycelial-qualification/src/ticket41"
uv sync --frozen --all-groups --offline --no-editable --no-build-isolation --reinstall-package mycelial-maf
.venv/bin/python -c 'from tools.service_image import prepare_image; print(prepare_image(image="mycelial-ticket41-compat:local"))'
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RETENTION_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_work_retention_postgres.py::test_registered_worker_input_reference_cannot_substitute_different_bytes -q --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-original-green.xml
MYCELIAL_SERVICE_IMAGE=mycelial-ticket41-compat:local MYCELIAL_RETENTION_INTEGRATION=1 .venv/bin/python -m pytest -c pyproject.toml .scratch/framework-implementation/evidence/41/disclosure_deadline_probe.py -q -s --tb=short --no-showlocals -p no:cacheprovider --junitxml=/tmp/ticket41-pressure-green.xml
```

The original regression case passes after correction: 1 passed, 87.91 seconds.
The first candidate pressure probe accepts requests in 2.163 and 4.710 seconds.
Its third request reaches the deadline and refuses in 5.131 seconds.
The probe initially assumes every constrained request must succeed, so that diagnostic assertion fails.
That assumption is invalid for an arbitrarily constrained source.
The retained probe records the public refusal and checks exact recovery instead.
The correction reduces authority requests; it cannot make every undersized host meet a fixed deadline.
A second diagnostic expects only 503, but receives a 403 after 5.220 seconds.
Its assertion also fails. A freshness guard can reject with 403 before transport returns 503.
Both diagnostic assertion failures remain in the evidence.
The retained probe records either public refusal without treating an undersized host as a product gate.
That final diagnostic revision is not rerun before this commit.
The deterministic native latency regression and original installed integration case pass.

Format, lint, strict mypy, import boundaries, contracts, and `git diff --check` pass.
Mypy checks 489 source files.
The full native suite and broader Linux cohorts remain scheduled after the remaining implementation.
No hosted Actions run. CPU pressure establishes a diagnostic mechanism, not host or workload qualification.
