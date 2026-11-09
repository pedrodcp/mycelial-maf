# Ticket 16 qualification notes

Runtime reviewed and exercised: `251f4eb`. Subsequent source changes are tests,
operator documentation and retained evidence, with no runtime behavior changes.

## Corrections and repeat scope

- Initial request fixtures selected a 240-second completion window against an
  inherited 180-second bound. Allocation correctly denied them. Tests now retain
  the inherited bound instead of extending an existing goal/request.
- The new scheduling table initially lacked an explicit runtime DML grant.
  `operator.grant_runtime` now grants only SELECT/INSERT/UPDATE on that table;
  fresh real PostgreSQL provisioning exercises the corrected grant set.
- Review found that per-task five-second observation gaps could prevent ageing
  over a saturated bounded scan rotation, and that owner ageing overrides were
  still rejected. Red regressions are retained. `251f4eb` adds observed scheduler
  uptime and pins validated owner ageing rules per task. Both review axes then
  report zero remaining findings.
- The concurrent prepare harness can encounter ordinary membership-query rate
  limiting before reaching capacity accounting. It retries only that same
  prepare, at most twice with one-second waits; it does not create a new request,
  job, allocation or authority. A competing start still receives busy and cannot
  oversubscribe capacity.
- The busy-test peer denial initially requested an owner scope from the issuer,
  which correctly refused token exchange before reaching the resource. The
  corrected test sends a valid peer-scoped DPoP token to the actual owner route
  and observes HTTP 401/403. A subsequent ordinary-delivery overload uses bounded
  retries of the exact same request/unit. Owner controls and all three accepted
  task completions are verified independently.
- The first full macOS attempt lacked sandbox permission to bind localhost.
  Five existing socket tests raised PermissionError. With loopback access the
  complete frozen suite passes 173 tests, with 200 explicit integration skips.
- Linux export first omitted linked tracker/workflow documents, causing document
  checks to stop before pytest. The retained exporter includes those documents;
  this does not execute or dispatch GitHub workflows.

- The first complete Linux run used the guest's group-writable default umask.
  One existing catalog-parser test consequently received unsafe_configuration_file
  before reaching its malformed-catalog assertion (172 other tests passed).
  Final Linux qualification uses the documented `umask 027` private-file profile;
  production catalog integrity checks were not weakened.

- An initial selected worker run failed in the module fixture's first network
  enrollment with `temporarily_unavailable` (three dependent setup errors, before
  worker execution). A clean rerun of all three selected cases passed without a
  source or deadline change. The initial cause is unconfirmed; this component
  evidence does not establish release-level startup reliability.

- An earlier shell aggregate returned 1 despite all four per-cohort reports
  showing passes. The retained Python driver then executed the same four cohort
  commands and captured exit code 0 for each, with no runtime/test changes.
  Qualification uses those confirmed results. The original aggregate cause is
  unconfirmed; no nonzero final command is treated as a success.

## Evidence boundaries

Reports retain actual outcomes. A superseded initial scheduling report contains
two passing cases and one test-setup failure; the corrected busy-case report
supplies that case's passing latest outcome. No selected case remains failing in its latest recorded run.
The source paths of the first two cases are unchanged by the busy-test correction.
All cases use the same reviewed runtime source.

Paths in retained reports are normalized for portability without changing outcomes,
counts, durations or assertions. Services use the existing rootful compatibility
fixtures; restricted workers use the separately delegated rootless engine. Native
interactive CLI transport, unselected opt-in cohorts, full rootless topology,
large-workload measurements, cancellation/report transport, checkpoint continuation,
decision execution and release gates are not established by this component run.
