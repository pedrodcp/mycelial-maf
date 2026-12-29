# Repository setup

Updated: 2026-12-28

## Project facts

- Project: **Mycelial — Multi-Agent Framework** (short name: Mycelial MAF).
- Repository: [pedrodcp/mycelial-maf](https://github.com/pedrodcp/mycelial-maf).
- Visibility: public since 2026-12-28.
- Licence: [Apache License 2.0](../LICENSE).
- Branches: `develop` is the default and integration branch. `main` holds releases.
  Agent-created work branches use the `codex/` or `claude/` prefix.
- Work tracking stays in local Markdown under `.scratch/`; see
  [the issue-tracker guide](agents/issue-tracker.md).

## Branch rules

GitHub enforces one ruleset for each long-lived branch. Both were read back on
2026-12-28:

| Rule | `develop` | `main` |
| --- | --- | --- |
| Pull request required | yes, 0 approvals | yes, 0 approvals |
| Deletion blocked | yes | yes |
| Force push blocked | yes | yes |
| Required status checks | six | seven |

Start with zero approvals while there is one maintainer. Do not require linear
history on `main`: a release uses a merge commit to keep shared ancestry.

`develop` requires `checks (ubuntu-24.04)`, `service-identity` and the four
`service-foundation` checks: `authority`, `delivery`, `policy` and `services`.
`main` requires these six and `checks (macos-15)`. The macOS check also runs on
pull requests into `develop`, but it does not block them, because GitHub has few
free macOS machines. Look at its result before a release.

GitHub finds a required check by its name. Change the rules when you rename a job
or a matrix entry, or no pull request can merge.

## Merging

- Squash and merge commits are enabled; rebase merging and automatic merging are
  disabled. See [CONTRIBUTING.md](../CONTRIBUTING.md) for the branch flow.
- Automatic branch deletion is disabled. Delete merged work branches manually.
- GitHub Issues, Projects, discussions, and the wiki are disabled.

## Workflows

- Three workflows run on pull requests: quality (Linux and macOS), identity
  compatibility and service foundation. They use only standard GitHub machines,
  which are free for public repositories.
- A fourth workflow, restricted workers, runs only when a pull request changes the
  restricted worker code, its tests or its image. It is not a required check.
- A fifth workflow, service qualification, runs the complete real-service suite in 16
  groups. Each group takes 15 to 80 minutes, and all groups together take about 100 minutes.
  It starts only by hand (Actions, "Service qualification", "Run workflow"), and it is not
  a required check. Each group also shows the published API operations that its tests
  used. `python -m tools.operation_coverage build/operations-*.json` merges these records
  and names each operation without an accepted or a refused real answer.
- A sixth workflow, macOS processes, runs the trusted-process flows on an Apple processor Mac
  [without containers](toolchain/host-processes.md). It starts only by hand and is not a
  required check. GitHub cancels it after 15 minutes if it has no free Mac; start it again.
- The two settings below were recorded on 2026-11-05 and not read back since.
- Actions are enabled with external actions limited to GitHub-owned actions;
  Marketplace verified publishers are not broadly allowed, and the additional
  allowlist is empty. Full commit SHA pinning is required.
- Workflow tokens default to read-only permissions. Actions cannot approve pull
  requests.

## Security

- Private vulnerability reporting is enabled. [SECURITY.md](../SECURITY.md) tells
  reporters how to use it.
- Dependabot security updates are enabled.
- Code scanning uses the default CodeQL setup for Python, Java and the workflows.
- Everyone can read the history and the workflow logs. Keep secrets, private data,
  real user names and computer names out of them. Older evidence files were
  redacted before the switch; `.scratch/framework-implementation/evidence/redaction.json`
  records how.
