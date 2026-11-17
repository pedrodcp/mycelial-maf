# Ticket 31: current-schema exporter classification and disk-loss drill

Baseline `4791057`, updated 2026-11-16. The refreshed real source-volume-loss
tracer first fails before backup at `backup_source_schema_incompatible` (4.71s).
Source classifications for migration47 observation and migration48 membership
recovery progress had been omitted. The strict exporter correctly rejects this
unknown source schema; the failure is preserved as a real integration regression.

The correction classifies the exact sorted source columns in versions47/48.
Exported TABLES and body catalogues remain unchanged. Source-local progress is
recognized for strict schema validation but remains excluded from archives.
Earlier source catalogues are unchanged; no serialized archive shape changes.

The installed drill passes (1 case, 15.55s) after frozen package reinstall. It
destroys only the isolated fixture source database volume, restores encrypted
control records using separately protected credentials and signer trust, and
checks excluded payloads and unavailable latest usage remain unavailable. The
independent pending intent survives source loss. Control RPO is 1.484430s and
read-only RTO is 9.216492s, both within the one-hour component gates. Fresh work
remains disabled. This is local Linux component evidence, not reference-host
workload/release qualification or a bound on recovery of all work.

## Standards

Fresh independent review: zero findings. Exact source columns match migrations,
archive allowlists stay unchanged, and the change follows the versioned pattern.

## Spec

Fresh independent review: zero findings. Dictionary unions preserve older source
catalogues; source progress gains no archive frames or restored authority.

Review totals: Standards 0; Spec 0. Native frozen catalogue compatibility, Ruff,
format, strict mypy and contract/document checks pass before commit.

## Reproduction

After frozen reinstall in the existing Linux source checkout:

```sh
MYCELIAL_SERVICE_IMAGE=mycelial-backup-compat:local MYCELIAL_AGE_BINARY=/tmp/mycelial-age-1.3.2 MYCELIAL_RESTORE_DISK_LOSS_INTEGRATION=1 .venv/bin/python -m pytest tests/integration/test_restore_disk_loss.py -v -s --tb=short --no-showlocals --junitxml=/tmp/31-v48-disk-loss-schema-green.xml
```

Complete source coverage, trusted baseline and live identity/membership,
supervisor/child/effect reconciliation remain pending. No complete restoration
of fresh-work authority or full-ticket readiness is claimed.
