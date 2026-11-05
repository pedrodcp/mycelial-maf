# 01: Lock the build and verification toolchain

Type: task
Status: ready-for-agent
Blocked by: None (can start immediately)
Milestone: M0
Execution: Implemented on `codex/01-locked-build-toolchain`; review and CI pending.
Updated: 2026-11-05

**What to build:** A developer can install the selected framework stack reproducibly and run the contract and quality checks from a clean environment.

## Acceptance criteria

- [x] Resolve one available, compatible, hash-locked build/test/runtime dependency set within the selected qualification lines; record the Python patch, tools, native dependencies and pinned image digests.
- [x] Frozen installation and the offline contract/OpenAPI verifiers succeed in a clean environment; Ruff formatting/lint, strict mypy and pytest have executable project commands and CI coverage.
- [x] Review advisory reachability and dependency/license inventory; prohibit legacy JOSE imports statically and at runtime without claiming the real identity integration has passed.
- [x] Unavailable artifacts, incompatible selected lines or a required security downgrade produce an explicit blocker rather than a silent replacement; CI has minimal permissions and SHA-pinned external actions.
- [x] Verify the applicable behaviour through public API/SDK/CLI surfaces or the explicitly scoped compatibility harness, including meaningful denial, race/fault and restart cases for the boundaries introduced here.
- [x] Run applicable formatting, lint, static type, contract and behavioural checks; record exact commands/configuration/results and map tests to the acceptance IDs without claiming later gates have passed.

## Verification scope

Acceptance IDs: A81, A85. This ticket contributes its stated slice of
these checks; cross-cutting acceptance remains pending until all required
slices and integrated qualification pass. The approved specification and
versioned profiles supply exact schemas, limits, invariants and test cases.

## Design basis

- Source milestone: [M0: Build/toolchain and contracts](../../framework/issues/01-toolchain-and-contracts.md).
- [Approved v0.1 specification](../../framework/spec.md).
- [Implementation and operations](../../framework/implementation-and-operations.md).
- [Workload and release gates](../../framework/workload-and-release.md).
- [Requirement/acceptance/test-family mapping](../../framework/traceability.json).
- [Versioned contracts and completed Q1–Q7 designs](../../../docs/contracts/v1/README.md).

## Comments

- 2026-11-05: User approved the 40-ticket breakdown and blocking edges. Published as specified work; implementation has not started.
- 2026-11-05: Claimed for implementation. Verify the selected artifacts, lock the build, and establish the documented checks before starting blocked tickets. Real identity compatibility remains assigned to tickets 02 and 03.
- 2026-11-05: Implemented the foundation and verified clean frozen installation. Local targeted tests, strict typing, Ruff and contract/OpenAPI checks pass. Review and full-suite/CI verification remain pending before completion.
- 2026-11-05: Independent standards/spec reviews found an in-process import race, static-scan gaps and isolated build dependencies outside the lock. Added regression tests and fixes, plus per-runner native inventory and an explicit evidence directory. The corrected two-stage frozen installation and all 23 tests pass locally; CI and final re-review remain pending.

## Answer

The [toolchain guide](../../../docs/toolchain/README.md) records installation,
commands, exact versions, native-library observations, image-manifest digests,
license/advisory review and A81/A85 slice mapping. The committed `uv.lock` stays
within all selected qualification lines, preferring the available Authlib 1.9.5
patch. No real identity or later release gate is reported as passing.

Evidence: `uv sync --frozen --all-groups --no-install-project --no-build --no-cache`
followed by `uv sync --frozen --all-groups --no-editable --no-build-isolation --no-cache`
in a separate empty environment; `ruff format --check .`, `ruff check .`, strict
`mypy`, `python tools/check_imports.py`, `python docs/contracts/v1/verify_spec.py`
and the full `pytest` suite (**23 passed**). A wheel/source distribution builds with
`uv build --no-build-isolation`. The platform-specific Python dependency audit
reports no known vulnerabilities; the inventory includes all locked packages.
The source/fixture schema remains unchanged. The final re-review and the new
Linux/macOS CI workflow are pending. Original review findings and resolutions
are recorded in the [review report](../reviews/01-code-review.md).
