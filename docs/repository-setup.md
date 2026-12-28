# Repository setup

Updated: 2026-11-05

## Confirmed decisions

- Project: **Mycelial — Multi-Agent Framework** (short name: Mycelial MAF).
- GitHub owner: `pedrodcp`.
- Repository: [pedrodcp/mycelial-maf](https://github.com/pedrodcp/mycelial-maf).
- Visibility: private initially.
- Branch structure: `main`, `develop`, and short-lived work branches.
- Agent-created work branches use the `codex/` prefix.
- Work tracking continues in local Markdown under `.scratch/`; see
  [the issue-tracker guide](agents/issue-tracker.md).

## Applied settings

- Visibility: private.
- Default branch: `main`; integration branch: `develop`.
- Squash and merge commits are enabled; rebase merging and automatic merging are
  disabled. See [CONTRIBUTING.md](../CONTRIBUTING.md) for the branch flow.
- Automatic branch deletion is disabled to preserve `develop` after release
  merges while branch protection is unavailable. Delete merged work branches
  manually.
- GitHub Issues, Projects, discussions, and the wiki are disabled. Local Markdown
  remains the work tracker; this setup does not create a Projects board.
- Actions are enabled with external actions limited to GitHub-owned actions;
  Marketplace verified publishers are not broadly allowed, and the additional
  allowlist is empty. Full commit SHA pinning is required.
- Workflow tokens default to read-only permissions. Actions cannot approve pull
  requests.
- Dependabot vulnerability alerts and automatic security fixes are enabled. There
  are no dependency manifests yet, so this does not establish dependency coverage.
- Repository commits use the GitHub noreply address for `pedrodcp` through local
  Git configuration.

## Branch-protection limitation

GitHub's branch-protection API returned HTTP 403 with: "Upgrade to GitHub Pro or
make this repository public to enable this feature."

The repository remains private. Neither `main` nor `develop` has enforced branch
protection. Pull requests, avoiding force pushes, and retaining both branches are
documented contributor rules, not server-enforced controls.

When private branch protection becomes available, require pull requests and
resolved review conversations on both branches, block force pushes and deletion,
and apply the rules to administrators. Start with zero mandatory second-person
approvals while there is one maintainer. Add actual required CI checks when they
exist. Preserve merge commits for release ancestry rather than requiring linear
history.

GitHub documents private branch-protection availability in its
[protected-branches reference](https://docs.github.com/en/repositories/configuring-branches-and-merges-in-your-repository/managing-protected-branches/about-protected-branches).

## Implementation follow-up

The initial commit contains planning documents, contribution guidance, and
repository hygiene files. No application implementation, CI workflow, or release
exists yet. The project now uses the [Apache License 2.0](../LICENSE). Paid
security features have not been enabled as part of this setup.
