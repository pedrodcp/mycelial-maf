## Implementation rules

- Follow current Python best practices, prioritising security. Apply the agreed security requirements in `.scratch/framework/spec.md` and use established security mechanisms.
- Treat external inputs as untrusted. Enforce authentication, authorisation, input validation, least privilege, and resource limits at the relevant execution boundaries. Keep secrets out of source code and logs.
- Use docstrings and comments to explain responsibilities, non-obvious decisions, assumptions, and security constraints. Prefer explicit control flow and clear code over dense expressions or unnecessary abstraction.
- Validate with `.venv/bin/python tools/check.py`, which runs lock verification, Ruff formatting and linting, strict mypy, import-boundary checks, contract verification, tracker consistency and pytest (`docs/toolchain/README.md` lists the individual commands). In a new worktree, and after editing package source, run `python3 tools/setup_worktree.py` first: the package installs non-editable, so each checkout needs its own synced `.venv`, and the script also enables the pre-push hook that runs `tools/check.py`. Add tests that verify security boundaries and meaningful behaviour; passing style checks is not evidence on its own.
- When in doubt during implementation, ask the user for guidance before proceeding with the uncertain part. Keep unresolved requirements and proposed behaviour explicit rather than silently choosing an interpretation.
- Keep the framework general-purpose. Dataset profiling is a reference application; its domain-specific behaviour belongs outside the framework core.

## Git workflow

Follow `CONTRIBUTING.md`: create `<agent>/<topic>` branches (`codex/` or `claude/`) from `develop`, target feature pull requests at `develop`, and use merge commits for releases from `develop` into `main`. Keep implementation work within the approved specification and resolve open design decisions before implementing dependent behaviour.

## Validation

- Run validation locally before each push. The GitHub workflows run on pull requests, on standard machines only. Merge when they pass.
- Run Linux-only checks (opt-in `MYCELIAL_*_INTEGRATION=1` cases) on a Linux machine with Docker, or with the "Service qualification" workflow. The trusted-process flows also run [without containers](docs/toolchain/host-processes.md) on an Apple processor Mac. For the other checks on a Mac, use a new Ubuntu machine in Lima; the machine `mycelial-qualification` of earlier PR notes is not available. The [two-host guide](docs/toolchain/two-hosts.md) has steps for Lima and WSL 2.
- Do not use `[skip ci]` in pull requests that change code or tests.
- Record exact commands, configuration, results and skipped checks in the PR. Local component validation does not establish Linux sandbox, workload or release qualification.

## Public repository

Everyone can read this repository, its history and its workflow logs.

- Never commit secrets, private data, real user names, computer names or home-directory paths. Check logs and evidence files for them before each commit.
- Print no secrets or private data in GitHub workflows. Give pull-request workflows no secrets and only read permissions.
- Do not describe an unfixed security problem in a commit, a pull request or a file. Follow `SECURITY.md`.
- The licence is Apache 2.0 (`LICENSE`). Add only code and files whose licence permits this use, and keep their notices.

## Agent skills

### Issue tracker
Local Markdown issues and specs live in `.scratch/`.
See `docs/agents/issue-tracker.md`.

### Triage labels
Use the five default triage roles.
See `docs/agents/triage-labels.md`.

### Domain docs
Single-context layout: root `GLOSSARY.md` and `docs/adr/`.
See `docs/agents/domain.md`.
