# Ticket 14 observed regressions

The focused development loop used `.venv/bin/python -m pytest tests/test_workers.py`
with specific `-k` selections before the complete 19-case run. The initial missing
implementation is retained in `process-red.xml`; `process-results.xml` records the
final focused suite. Subsequent full-suite evidence includes these tests again.

- A worker that never consumed a large input blocked relay writes past its deadline.
  An independent supervisor watchdog now enforces the original absolute deadline.
- UTF-16 JSON could be accepted by a generic JSON decoder. Frames now require UTF-8.
- Owner result error responses were decoded using the 16 MiB success limit, which
  exceeded the identity JSON decoder's supported bound and obscured 404/410/403.
  Error bodies retain a separate 64 KiB bound and safe error categories.
- A staged reference with an object-valued artifact ID escaped as `AttributeError`.
  Type/digest/UUID checks now reject it safely. The real service stays responsive.
- Two 9 MiB staged files exceeded the aggregate allowance while each individually
  passed. Shared staging accounting now holds a nonblocking cross-process lock;
  consumed files are reclaimed before later transfers.
- Worker broker context included string-valued limits metadata in an integer-only
  inherited-limits map. Context now passes only numeric limits to the broker.
- The initial broker test used GET with a body against a body-forbidding health
  route. The test now targets the existing real HTTPS synthetic effect ledger,
  verifies one applied effect and keeps its synthetic credential in the broker.
- The Linux combined fixture was OOM-killed with exit 137 under a shared 256 MiB
  service limit (`worker-combined-fixture-oom-red.xml`). Only worker-enabled
  fixtures now allow 768 MiB/2 CPUs/64 MiB tmpfs across the runtime, supervisor and
  worker/schema helper. Worker-specific bounds and ordinary service fixtures are
  unchanged. This is not evidence for the production container layout.

No permission check, deadline, input/output validation or retry expectation was weakened
in response to a failing test. Earlier pre-diagnostic transport failures are
consistent with the confirmed fixture OOM but were not individually proven to
have the same cause.

Cold-start authentication regression: `worker-auth-lock-red.xml` records an
authentication proof storage timeout (SQLSTATE 57014). A separate temporary debug
image emitted only safe fault categories and query labels. A network-disabled
container measurement of `validate_schemas([{"type":"object"},{"type":"object"}])`
reported 1.021262786 seconds cold and 0.00005154 seconds cached. Immutable definition
reads had launched that helper while holding the storage lock; the control pool's
statement timeout is one second. `c1b0300` removes repeated application-schema
subprocess validation from that read path, preserving registration/activation
validation and exact immutable-body/current-authority checks. The cold restart
case stays strict about progress HTTP failures. All temporary probes were removed.

The final Linux default suite exposed `BrokenPipeError` while closing buffered
input after a supervisor deadline (`worker-pipe-close-red.xml`). `2b6f3ba` catches
only this close error and still waits for the supervisor's observed exit. The
existing `test_supervisor_deadline_stops_worker_that_never_reads_input` remains
unchanged, including its time bound and failed-execution expectation. This final
worker-only cleanup delta is revalidated with the targeted regression, complete
worker cohort, and full macOS/Linux quality suites. Other integration test inputs
and implementation paths are unchanged from the retained `c1b0300` baseline.
