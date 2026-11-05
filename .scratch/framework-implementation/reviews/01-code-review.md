# Ticket 01 code review

Compared with `936b8a6c8ea2368b31949aef86aa7f0878756d15`, the `develop` baseline.
Independent fresh-context reviewers checked standards and specification separately.

## Standards

The original review identified three security-boundary defects:

- Startup checked loaded modules before installing its finder. A concurrent
  import could pass between them. Install the finder first and use a guarded
  public import probe that waits for any earlier module load; only the finder's
  dedicated denial establishes safe startup. A paused-loader regression failed
  before the fix and passes afterward. Code already loading cannot be undone;
  it causes SDK startup to fail.
- Directory globbing silently skipped symlinked source directories. Traverse
  explicitly, reject symlink entries and propagate traversal errors. The
  symlink-directory regression failed before the fix and passes afterward.
- Literal relative dynamic imports were missed. Resolve the literal package/name
  with `importlib.util.resolve_name`; positional and keyword-package regressions
  failed before the fix and pass afterward.

The reviewer also suggested centralising repeated bounded subprocess execution
in tests. A focused `run_python` helper now preserves explicit scenarios while
sharing the timeout, interpreter and capture settings.

## Spec

The original review found that `uv sync`'s default isolated editable build could
resolve Hatchling transitives and `editables` outside `uv.lock`. The corrected
installation first installs locked dependency wheels without building the project,
then installs the project noneditably using those installed build tools. Unhashed
isolated source builds are denied. A fresh empty environment successfully ran
this exact two-stage installation.

The macOS workflow also needed its own `build/` directory before writing SBOM
output. Both platforms now create it while recording native-library evidence.

The reviewers found no scope creep. Keycloak identity, deployment, isolation and
release gates remain pending in their owning tickets.

Initial review: three standards defects and one specification defect, all
addressed. Final independent re-review of `b5ddfa3`: **0 remaining standards
findings; 0 remaining specification findings**. Both reviewers confirmed their
findings were resolved; the standards reviewer reran all 23 tests successfully.
