# Pagination diagnostic comparison

Installed framework source: `678663f`; unchanged local Linux component VM profile and service image. No deadline or resource expansion.

## Reproduction

Original final core run: 15 passed, 1 failed, 225.687 seconds. Suite timestamp `2026-11-12T09:13:23.721535+00:00`; the failing pagination case took 30.782 seconds. Docker PostgreSQL OOM event epoch `1794475028` aligns with suite end (`09:17:09.4 UTC`).

Exact test: `tests/integration/test_retention_cleanup_postgres.py::test_maintenance_progress_and_owner_pagination_reach_later_candidates`.

The no-locals targeted replay (`bash /tmp/29-pagination-probe.sh`, preserved alongside its plugin) reproduced:

- Public first page: 1.416 seconds, successful.
- Public next page: 1.217 seconds, `temporarily_unavailable`; underlying `JSONDecodeError`, mapped to `identity_endpoint_unavailable`.
- New PostgreSQL OOM event epoch `1794475251` during the same fixture. Immediate direct previews encountered PostgreSQL recovery/connection errors. No SQL statements, parameters or credentials were emitted by diagnostic markers.
- Wait samples were empty and do not establish a storage lock cause.

## Scoped optimizer comparison

`bash /tmp/29-pagination-jit-probe.sh` first inspected the trusted installed candidate function body via `pg_proc.prosrc` and `EXPLAIN (FORMAT JSON)`, printing only summary metadata:

- Estimated total cost: 1,500,942.53.
- JIT: 273 functions; inlining, optimization, expressions and deforming enabled.
- Plan: 98 nodes, 32 hash nodes, no sort nodes.

It then set `jit=off` only on `control.retention_candidates()` in the disposable fixture database. This is a diagnostic database setting, not a framework source change.

- Public first page: 0.131 seconds, successful.
- Same first page directly: 0.008 seconds, successful.
- Public next page: 0.106 seconds, successful.
- PostgreSQL cgroup memory samples: 216,010,752–224,759,808 bytes; peak 225,017,856 bytes, below the existing 256-MiB cap.

The comparison stopped on a diagnostic-only direct next-page `invalid_request`: the harness identity differs from the public HTTP identity, and pagination correctly binds cursors to the principal. Thus this run is **not** a complete scenario pass. Both public pages succeeded under the scoped setting; the unchanged public regression must be rerun against the actual source fix.

The measurements support a minimal function-local JIT setting and a complete public regression rerun. They do not establish that every earlier transient setup failure had this cause.

All temporary VM probe scripts were removed after preservation. Framework source and resource/deadline settings were not changed by the diagnostic agent.
