# Ticket 17 qualification notes

Runtime source: `fd233a5`. Fixed review base: `2590cd2`.

- Red/green: the new native requested-stop case initially returned `failed`.
  Both reading and blocked-input cases now produce trusted stopped evidence;
  an expired predispatch job is classified never-started without executing code.
- A native intermediate run detected an unknown supervisor exit during cold
  startup: importing application channel/schema code delayed signal-handler
  installation. A dependency-light shared limits module removes that delay.
- Independent review found restricted stopping blocked behind synchronous broker
  I/O and cancellation/expiry races before physical dispatch. Independent watchers,
  certificate-bound stable close/tombstones and explicit never-started evidence
  address those cases. Both review axes have zero remaining findings.
- Initial real cancellation matrix: 5 failures. A negative-auth test incorrectly
  requested an issuer-forbidden owner scope; it now presents a valid peer token
  to the owner route and verifies endpoint denial. The fixture also lacked the explicit
  owner task-management grant, cancellation timestamps used a noncanonical UTC
  suffix, and the short-deadline fixture had invalid ordering. Corrected the
  fixture, canonical timestamp serialization and terms; all original reports stay
  available without converting failures into passing evidence.
- Second matrix: 5 passes / 1 failure. The failure was an expected SDK category
  (`deadline_reached` versus its established safe `content_expired` mapping for
  HTTP 410). The corrected owner case and strengthened real runner-boundary race
  case are separately rerun against the final source.

The full quality suites explicitly skip opt-in integration tests. Selected real
Linux cohorts provide their own reports and actual exit codes; counts must not
merge skipped tests into passing results. No unresolved transient observation is
being treated as a qualification pass.
