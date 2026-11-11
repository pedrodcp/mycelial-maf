# Ticket 24 local qualification observations

- The red Linux tracer failed with `ModuleNotFoundError` for the not-yet-implemented
  renewal module. The first implementation run then exposed missing grants on the
  new tables. Operator provisioning and startup grant probes now include the
  minimum grants; immutable renewal records have no UPDATE/DELETE grant.
- A synthetic check mistakenly referred to `input` rather than `channel.input`;
  the unknown outcome correctly denied planning. The fixture now uses the public
  job channel input API.
- Renewal cleared the final budget blocker but initially retained `blocked` with
  an empty blocker list, which the GoalRecord contract rejected. Renewal now
  returns that goal to active only when no other blocker remains.
- A denial test initially expected an internal service fault name over HTTP. The
  public API intentionally projects that lifecycle denial as bounded `conflict`;
  the test now asserts the public result.
- Initial native quality in the restricted sandbox had five socket-permission
  failures in existing broker, browser listener and identity deadline tests
  (`PermissionError: Operation not permitted`). The same full checks with local
  loopback permission passed: 225 tests, 310 explicit integration opt-in skips.
- An initial CLI documentation check used `policy` as a command group. The actual
  public group is `definition`; the guide and retained help evidence use it.

- The allocation cohort initially used the default two-second trusted-check
  window and retained an unknown check outcome, correctly denying new work. The
  component fixture now explicitly activates `plannerSeconds=10` before submitting
  its standing goal, matching the existing planning/outcome harness. Raising a
  current profile after admission cannot widen a root's already inherited bound.

Production defaults, authority and isolation constraints remain unchanged. These
are component observations, not release or deployment qualification.

Retained log/XML reports have trailing whitespace removed for repository source hygiene; test names, outcomes, timestamps and diagnostic text are otherwise unchanged.
