# Ticket 31: current denial overlay and cleanup interaction

Frozen seven-file candidate from `b88bdc3`, exported to
`/private/tmp/31-denials-candidate`. No whole-ticket readiness is claimed.

## Standards

No hard documented-standard violations. One optional judgement: the new target
context repeats marker/role/metadata checks in existing status and raw inspection.
Centralizing those existing readers on the new context is a review-stage follow-up;
the context also rejects accidentally installed ordinary service schemas. This
heuristic finding is separate from security/spec findings.

## Spec

Zero actionable findings in this slice: fresh authenticated complete custody
prefix and matching terminals, separate monotonic target evidence, immutable raw
archive, effective session/lease revocation, held accounting preserved and all
source scopes still quarantined. The cleanup correction accepts a stricter
committed DB bound under an older runtime file and rejects unapplied shorter files.

## Verification

Overlay setup initially used the age executable as a directory (64.65s); that
configuration failure is retained separately. Correcting the configured path
reaches the actual missing SDK capability red (67.74s), after the real archive,
post-backup captured revocation and quarantine import succeed. Its implementation
then applies and inspects that exact revocation under a genuine separate reader
UID, invalidates old session/coordinator grants, preserves running work and holds,
and retries without rewriting the imported DTOs.

The separate outage red (18.29s) observed committed expiry and denied owner access
but an expired payload surviving public cleanup with `policy_sync_required`.
Allowing authoritative shorter DB periods corrects the ownership mismatch.
The combined candidate passes all three installed cases (115.71s): normal floor,
outage floor/cleanup and current-denial overlay. Native Ruff, formatting and strict
mypy pass (331 files). Reviewers performed read-only inspections and no VM runs.

The candidate was installed with `uv sync --frozen --all-groups --no-editable
--no-build-isolation --reinstall-package mycelial-maf --offline`, then built with
`tools.service_image.prepare_image(image="mycelial-backup-compat:local")` in the
existing Linux VM. Test command:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local \
MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2 \
MYCELIAL_RECOVERY_RETENTION_FLOOR_INTEGRATION=1 \
MYCELIAL_RESTORE_DENIALS_INTEGRATION=1 \
.venv/bin/python -m pytest \
  tests/integration/test_recovery_retention_floor_postgres.py \
  tests/integration/test_restore_denials_postgres.py -v --tb=short --no-showlocals \
  --junitxml=/tmp/31-floor-outage-and-denials-green.xml
```

Raw logs/XML are in `evidence/31/`. Broader source capture, completeness, live
reconciliation, fault cases and final whole-ticket validation/review remain
pending. Local components do not qualify the reference workload or release.

The optional boundary consolidation is now closed: status and raw inspection
reuse `open_restore_target`. A separate read-only re-review reports no new
findings and confirms marker, role, metadata, pagination and disposal behavior.
All four affected installed cases pass (145.88s): current denials with custody
stopped and a reader-only volume lacking the writer password, actual 42501 denial
of reader mutation of both evidence tables, original safe import, signed plaintext
tamper rejection, and lost-reply/reader privilege boundaries. Accepted evidence
floors and denials survive the outage unchanged; restart is idempotent. The frozen
review candidate also passes Ruff, formatting and strict mypy (331 files).
