# Contributing to Mycelial

## Current stage

The repository contains the implementation-ready v0.1 specification, with Q1–Q7
design decisions closed. Each ticket's `Status:` line in the
[implementation map](.scratch/framework-implementation/map.md) records progress.
Follow [AGENTS.md](AGENTS.md), the [specification](.scratch/framework/spec.md) and
the [milestone map](.scratch/framework/map.md). A ready
ticket is specified work, not a report that its implementation/tests passed.

## Branches and pull requests

- `main` holds the accepted project baseline and release-ready changes. Its existence does not imply a released product.
- `develop` is the default branch. It integrates reviewed work for the next
  release.
- Create short-lived work branches from the current `develop`. Agent-created
  branches use `<agent>/<topic>`, such as `codex/<topic>` or `claude/<topic>`.
- Open feature and documentation pull requests against `develop`. Squash merge
  these pull requests to keep each completed change together.
- Open release pull requests from `develop` into `main`. Use a merge commit to
  preserve shared ancestry between the long-lived branches.
- If an urgent fix goes through a pull request into `main`, merge `main` back
  into `develop` through another pull request before continuing related work.
- Keep `main` and `develop`; delete merged short-lived branches. Do not force-push
  or delete either long-lived branch.

Use pull requests even when working alone. A second person's review is optional
until there is another maintainer. GitHub rules require a pull request for both
long-lived branches and block their deletion and force pushes;
[repository setup](docs/repository-setup.md) records the settings.

## Verification and security

For documentation changes, verify relative links, Markdown formatting, and
`git diff --check`. For implementation changes, run the formatting, linting,
type checks, and meaningful tests required by the affected code. The
[toolchain guide](docs/toolchain/README.md) documents frozen installation and the
executable quality/test commands. Three GitHub workflows run on each pull request:
quality (Linux and macOS), identity compatibility and service foundation. Merge
only when they pass. They do not replace the deployment and release qualification
gates. Do not use `[skip ci]` in pull requests that change code or tests.

This repository is public. Keep credentials, local configuration, runtime data,
private datasets, real user names and computer names out of commits, logs and
evidence files. Use synthetic data for examples. Commit reviewed, explicit file
lists. Report security problems privately, as [SECURITY.md](SECURITY.md) explains.
Actions workflows must use minimal permissions and pin external actions
to full commit SHAs. Do not execute untrusted pull-request code with privileged
credentials.

Record work in the [local Markdown tracker](docs/agents/issue-tracker.md).
GitHub Issues is off.

## Licence

Mycelial uses the [Apache License 2.0](LICENSE). Unless you clearly state
otherwise, a contribution that you submit is under the same licence.
