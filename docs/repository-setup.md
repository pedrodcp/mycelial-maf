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
| Required status checks | none | none |

Start with zero approvals while there is one maintainer. No rule makes GitHub wait
for the workflows, so contributors must merge only when they pass. Do not require
linear history on `main`: a release uses a merge commit to keep shared ancestry.

## Merging

- Squash and merge commits are enabled; rebase merging and automatic merging are
  disabled. See [CONTRIBUTING.md](../CONTRIBUTING.md) for the branch flow.
- Automatic branch deletion is disabled. Delete merged work branches manually.
- GitHub Issues, Projects, discussions, and the wiki are disabled.

## Workflows

- Three workflows run on pull requests: quality (Linux and macOS), identity
  compatibility and service foundation. They use only standard GitHub machines,
  which are free for public repositories.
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
- Everyone can read the history and the workflow logs. Keep secrets, private data,
  real user names and computer names out of them. Older evidence files were
  redacted before the switch; `.scratch/framework-implementation/evidence/redaction.json`
  records how.
