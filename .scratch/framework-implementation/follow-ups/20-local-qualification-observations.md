# Ticket 20 local qualification observations

- The first new trusted-process action regression failed: a decision worker could
  call an accidentally supplied action callback. Explicit role checks in both
  runtime runners fix this; the focused regression then passed.
- Initial local VM setup used `python`, absent from PATH, rather than the pinned
  `uv` bootstrap; the frozen two-stage sync then succeeded. One evidence redirection
  preceded creating `build/`; creating it fixed the invocation. Directly executing
  `tools/restricted_image.py` could not import `tools`; the supported module form
  `.venv/bin/python -m tools.restricted_image` succeeded. These are invocation
  corrections, not runtime compatibility findings.
- Initial real decision qualification failed while settling a stopped job because
  `WorkerJob` correctly required `supervisorEvidenceRef`. The runtime now persists
  typed `SupervisorStopEvidence` in the existing evidence ledger and references it
  before committing the closed session/capacity release. The next four-case matrix
  passed. `20-decisions-initial.*` retains the original failure.
- Initial independent Spec review found the custom-check profile omitted
  `require_approval` and bounded evidence from the approved policy design. Fixed
  in `a07e058`; real precedence cases cover custom approval and denial, declarative
  denial and approval, and ordinary allow. Independent re-review has no findings.
- The expanded matrix passed 11 cases but the last started-worker recovery test
  expected a duplicate-ID error from replaying the original absolute deadline;
  the launcher returned `job_authority_unavailable` first. The test now supplies
  a fresh deadline on the same spent job ID to isolate the persistent launch
  fence, while preserving the original invocation record. The earlier result is
  retained in `20-decisions-before-delayed-assertion.*`.
- The first native full suite had 202 passed / 248 explicit integration skips and
  five failures. All five fail at local `socket.bind` with `PermissionError:
  Operation not permitted` under the workspace sandbox. The final native run uses
  authorised loopback access. `native-quality-sandbox.*` retains the original run.

No authentication, schema, deadline, action-scope, activation, stopping-evidence
or capacity guard was relaxed to obtain passing results. Full component and
release qualification remain separate; consult the final command ledger and PR
record for final outcomes and exact source phases.
