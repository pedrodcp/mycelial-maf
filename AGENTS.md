## Implementation rules

- Follow current Python best practices, prioritising security. Apply the agreed security requirements in `.scratch/framework/spec.md` and use established security mechanisms.
- Treat external inputs as untrusted. Enforce authentication, authorisation, input validation, least privilege, and resource limits at the relevant execution boundaries. Keep secrets out of source code and logs.
- Keep code consistently formatted and human-readable. Use descriptive names, focused functions, and explicit control flow so the purpose of each block is understandable.
- Use docstrings and comments to explain responsibilities, non-obvious decisions, assumptions, and security constraints. Prefer clear code over dense expressions or unnecessary abstraction.
- Use formatting, linting, static type checks, and tests appropriate to the implementation. Verify security boundaries and meaningful behaviour rather than relying on style checks alone.
- When in doubt during implementation, ask the user for guidance before proceeding with the uncertain part. Keep unresolved requirements and proposed behaviour explicit rather than silently choosing an interpretation.
- Keep the framework general-purpose. Dataset profiling is a reference application; its domain-specific behaviour belongs outside the framework core.

## Git workflow

Follow `CONTRIBUTING.md`: create `codex/<topic>` branches from `develop`, target feature pull requests at `develop`, and use merge commits for releases from `develop` into `main`. Keep implementation work within the approved specification and resolve open design decisions before implementing dependent behaviour.

## Validation while GitHub Actions is unavailable

- Run validation locally, including the existing local Linux compatibility VM when required. Do not dispatch GitHub Actions for validation.
- Include `[skip ci]` in commits and PR titles while this block remains in effect.
- Record exact commands, configuration, results and skipped checks in the PR. Local component validation does not establish Linux sandbox, workload or release qualification.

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
