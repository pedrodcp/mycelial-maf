# Ticket 31: authenticate retained coordinator publication evidence

Status: final six-case Linux cohort passes (88.37s). Baseline `b9ac054`.
Updated 2026-11-16. No schema or journal-wire change is introduced.

## Reproduced boundaries

The membership receipt review prompted an audit of the earlier fencing barrier.
It trusted non-NULL local terminal progress without authenticating the receipt.
The actual source runtime role can corrupt only that pending local marker after
a real SQL commit and stopped custodian. Independent custody remains untouched.

The first probe runs while the source lease remains live: the corrupted marker
passes the barrier, but acquisition returns false (10.69s). This is not evidence
of granted authority. The stronger red waits for actual PostgreSQL-observed
lease expiry; the real source then acknowledges/fences generation 2 while the
original independent transaction remains pending (18.59s).

The first correction verifies the selected saved intent/terminal and exact
capsule/transaction/generation binding, before both publication and fresh use.
Its five-case cohort passes (59.16s). Spec review identifies a history gap: a
newer genuine terminal can hide an older malformed non-NULL marker.

A genuine pre-fix image is built from the exact committed `b9ac054` archive.
Its real installed SDK creates generation 2 with authentic independent receipts
beside the original corrupted marker. No historical SQL after-image, journal or
permission is fabricated. The initial explicit fence probe lacks the old
process-local monotonic lease, so its `coordinator_fenced` result (20.74s) is not
a successful-grant red. The corrected regression observes both actual lease
expirations, then latest-only code acknowledges/fences generation 3 despite the
original independent transaction remaining pending (29.60s).

The final correction authenticates every retained relay with a bounded
`MAX_OUTBOX + 1` query. More than 1,024 rows denies use. Each receipt must verify
under the protected profile's active registered key, domain, authority, stream
and epoch. Each row must bind its transaction, phase, generation, intent hash,
transition digest and terminal sequence. An explicitly requested generation must
exist. Global NULL-terminal denial remains. There are no external RPCs while SQL
locks are held; receipt verification is local cryptography and protected file I/O.

This bounded scan adds per-barrier verification work. No cache or compaction is
introduced that could hide changed source-local evidence; reference-host
performance remains unqualified.

The corrected historical fence assertion uses genuine old holder/generation
identifiers and checks signature rejection before ordinary process-lease denial.
It never invents a new process-local validity interval or claims old process
recovery. The original independent transaction must remain pending, and no new
source generation may commit after the final correction's denial.

## Reproduction

From the native checkout, create the exact reviewed baseline artifact:

```sh
git archive --format=tar --output=/private/tmp/31-receipt-baseline-b9ac054.tar b9ac054
/opt/homebrew/bin/limactl copy /private/tmp/31-receipt-baseline-b9ac054.tar mycelial-qualification:/tmp/31-receipt-baseline-b9ac054.tar
```

On the existing VM, build the old code in isolated temporary storage using the
already installed frozen toolchain:

```sh
mkdir -p /tmp/mycelial-receipt-baseline-b9ac054
cd /tmp/mycelial-receipt-baseline-b9ac054
tar -xf /tmp/31-receipt-baseline-b9ac054.tar
source "$HOME/mycelial-qualification/toolchain-env.sh"
"$HOME/mycelial-qualification/src/retention/.venv/bin/python" -c 'from tools.service_image import prepare_image; prepare_image(image="mycelial-receipt-baseline-b9ac054:local")'
```

The tested old image digest is
`sha256:73316d3f2b2aaa7b11e6bf5e8c3f56353a4a1ee614813568620b611f30fd4e1a`.
After syncing the current source into the ordinary VM checkout, run its frozen
`uv sync --frozen --offline --all-groups --no-editable --no-build-isolation
--reinstall-package mycelial-maf`, build `mycelial-backup-compat:local` with the same
`tools.service_image.prepare_image` helper, and run
`run-coordinator-receipt-characterization-linux.sh` from this evidence directory.
Without the explicit pre-fix image environment flag, the upgrade-history case
skips; such a run is not reported as six passing cases.

## Standards

Fresh final review reports zero hard violations or actionable heuristic findings.
The shared row validator keeps publication and fresh-use binding checks together.
The finite scan and real runtime-role tests follow the repository's security and
resource-boundary rules.

## Spec

Fresh final review reports zero actionable within-slice defects after replacing
latest-only validation with bounded whole-retained-history verification. It
confirms that independent pending obligations survive lease expiry and that a
newer genuine receipt cannot conceal older malformed source-local progress.

Final source-review counts: Standards 0; Spec 0. The final installed Linux cohort passes six cases in 88.37s.

## Limits

This is retained local evidence integrity, not complete fencing coverage,
a capture baseline, source epoch qualification or current restored authority.
Other capture families need their own receipt-authentication audit. Broader
owning-source capture, live reconciliation, final drill and full-ticket checks
remain pending. No hosted Actions, reference-host workload or release gate is
established by the local Linux tests.

Native Ruff, format, strict mypy (369 files) and import checks pass. XML reports
with pytest trailing spaces retain exact original bytes in deterministic
`.xml.raw.gz` companions; readable copies normalize only trailing line whitespace.
