# Contributing to Mycelial

## Current stage

The repository contains the implementation-ready v0.1 specification, with Q1–Q7
design decisions closed. Build, identity and private service foundations are being
implemented through reviewed tickets; integrated application and release
qualification remain pending.
Follow [AGENTS.md](AGENTS.md), the [specification](.scratch/framework/spec.md) and
the dependency-ordered [implementation map](.scratch/framework/map.md). A ready
ticket is specified work, not a report that its implementation/tests passed.

## Branches and pull requests

- `main` holds the accepted project baseline and, once implementation starts,
  release-ready changes. Its existence does not imply a released product.
- `develop` integrates reviewed work for the next release.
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
until there is another maintainer. Enforcement depends on the repository's
available branch-protection features; [repository setup](docs/repository-setup.md)
records the settings actually applied.

## Verification and security

For documentation changes, verify relative links, Markdown formatting, and
`git diff --check`. For implementation changes, run the formatting, linting,
type checks, and meaningful tests required by the affected code. The
[toolchain guide](docs/toolchain/README.md) documents frozen installation and the
executable quality/test commands. The quality workflow checks Linux and macOS;
it does not replace the deployment and release qualification gates.

Keep credentials, local configuration, runtime data, and private datasets out of
commits. Use synthetic data for examples. Commit reviewed, explicit file lists.
Future Actions workflows should use minimal permissions and pin external actions
to full commit SHAs. Do not execute untrusted pull-request code with privileged
credentials.

Record work in the [local Markdown tracker](docs/agents/issue-tracker.md).
Creating this repository does not move that tracker to GitHub Issues.
