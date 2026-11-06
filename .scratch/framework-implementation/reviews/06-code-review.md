# Ticket 06 review

Fixed point: `b6ec0330c0c90509eb5be5893f3ac16b94fd9d68` (current `develop`,
including merged ticket 05). Originating ticket:
[06 — Deliver messages durably under bounded capacity](../issues/06-durable-bounded-delivery.md).

The implement skill's final code-review workflow used separate fresh-context
Standards and Spec reviewers, with independent follow-ups through implementation
`28314e3`, the qualification coverage/runner preparation at `f4b6f9f`, and the
real-adapter/fault-isolation corrections through `1a81602`.
The implementation used the existing public HTTP/SDK/CLI and explicit real
PostgreSQL compatibility seams under the user's instruction to assume defaults.

## Standards

Final report: **zero documented-standard violations and zero actionable smell
findings**. Initial judgment-call duplication findings were resolved: one bounded
schema runner now serves capability and event validation, and one authenticated
transport helper serves network and delivery SDKs. Destination construction and
response identity checks remain in the owning clients.

The reviewer independently inspected the dynamic readiness callback, degraded
startup regression, disk advisory locks and the final storage-before-disk lock
ordering correction and blocking-interaction regression. No full suite was run
by the review agent; runtime qualification is separately recorded below. The
final test/CI follow-up also reported zero Standards/security/operational findings.

## Spec

Final report: **zero remaining actionable Spec findings** within ticket 06's
explicit compatibility boundary. Review identified and resolved:

1. Ordinary owner event uploads initially used management sockets. Publication now
   uses the public listener, ordinary executor/authentication/DB pools and ordinary
   body reservations. Shared rate budgets reserve final burst permits for control.
   The real HTTP regression combines incomplete event uploads with authenticated
   management diagnostics.
2. Dynamic disk readiness initially prevented control startup under pressure.
   Mandatory schema/identity/durability startup checks now remain separate from
   ordinary work readiness. Real container restarts cover high, stale and missing
   disk telemetry, preserving degraded owner diagnostics and committed retries.
3. Processing's disk-before-storage lock order could form a three-way cycle with
   another admission and an exclusive monitor update. All charged admission and
   processing paths now lock storage before disk; a real PostgreSQL blocking
   regression covers that ordering.

4. Real qualification exposed Psycopg's refusal to decode PostgreSQL's `-infinity`
   lease marker through `SELECT o.*`. Dispatch now selects only the exact ID,
   digest, attempt generation and body it needs. Independent review confirmed
   all downstream fields are covered and no lease sentinel crosses the adapter.

The final harness follow-up also confirmed synchronized disk fault injection,
fresh PostgreSQL statistics for lock-wait observations and the shared database
outage as the last test, protecting issuer-dependent cases from that intentional
fault. Both review axes report zero remaining actionable findings.

The reviewer confirmed no approved requirement permits arbitrary new receipts to
bypass full queue limits. Existing-control updates use the explicitly trusted
safety ledger and 4 MiB reserve; new payload writes still require physical
persistence and the 256 MiB payload ceiling. No extra payload reserve is invented.

Live peer authority, business processing, task execution/cancellation, retention,
restoration and full release qualification remain in their owning tickets. Final
review also confirmed simultaneous coordinator startup and both outbox/payload
exhaustion coverage, with no additional Spec findings.

## Verification

The full local frozen checks on the reviewed source passed **123 tests** with
**54 explicit Linux opt-in skips** (56.71 s). A subsequent added PostgreSQL
lock-order case increases opt-in coverage; final CI results and exact qualified
commit are recorded in the ticket Answer. Ruff, strict mypy, import/contract and
specification checks passed. The source/wheel build passed, with packaged migration
`0003_delivery`, exact schema identity and private runtime/password exclusions.

An initial sandbox run could not bind the localhost sockets used by two existing
login/deadline tests. Rerunning the full check with localhost access passed; those
failures are not attributed to application behavior. Linux service/issuer tests
are not represented by the local opt-in skips. See the ticket Answer for the real
qualification runs and acceptance contributions.


At qualified code/test candidate `1a81602`, [real Linux service qualification](https://github.com/pedrodcp/mycelial-maf/actions/runs/42239845527)
passes **11 delivery cases** (177.664 s) and **13 existing service/directory cases**
(425.203 s), zero failures/errors/skips. [Final Linux/macOS quality](https://github.com/pedrodcp/mycelial-maf/actions/runs/42239845553)
passes **123 tests / 55 opt-in skips** on both OSes, frozen builds, dependency audit
and native/license inventories. The qualified wheel SHA-256 is
`fc899fddc29cb7a3f119c9896beb9467880383636ba4ba2c2ebfb4aee5549a6f`.
Only tracker/evidence documentation follows the qualified source. Neither axis
nor these compatibility results establishes a complete acceptance/release gate.
