# 57: Keep schema-check subprocesses within their limit on slower hosts

Type: task
Status: done
Blocked by: None
Milestone: M6
PR: [#38](https://github.com/pedrodcp/mycelial-maf/pull/38)
Updated: 2026-11-23

**What to build:** Every schema check runs in a fresh subprocess with a hard
5-second limit. On slower hosts, `import jsonschema` alone took about 2.2–2.7 s,
because `jsonschema._format` eagerly imports `rfc3987_syntax`, which builds a
Lark IRI grammar (~1.7 s). Checks then exceeded the limit (`rate_limited`), and
services failed to start.

## Acceptance criteria

- [x] Defer the IRI grammar build until an `iri`/`iri-reference` format is actually checked, with validation semantics unchanged.
- [x] Show that the subprocess cost drops and that previously failing timing tests pass.
- [x] Add an opt-in for running the service fixture on rootless Docker hosts, for local development only.

## Answer

- `mycelial/_lazy_formats.py`, installed by `mycelial/__init__`, puts a lazy
  stand-in for `rfc3987_syntax` in `sys.modules`. It exposes
  `is_valid_syntax`, which loads the real package on first use. Import-system
  dunder probes never trigger loading. No bundled schema uses IRI formats.
- Measured on WSL2 (CPython 3.14.7): `import jsonschema` dropped from 2.15 s to
  0.38 s, and a schema-check subprocess run takes 0.29 s.
- `tests/test_lazy_formats.py`: the grammar isn't loaded at import time; `iri`
  validation accepts a valid IRI and rejects an invalid one with the real
  checker; and the real module is loaded afterwards.
- `tests/test_decisions.py`: **all tests pass** (89 with `test_reference_apps`),
  including the 9 that previously failed in this environment.
- Harness: `MYCELIAL_FIXTURE_ROOTLESS=1` runs fixture service containers as
  container root, which maps to the unprivileged host user on rootless Docker.
  Capabilities stay dropped, and the default is unchanged. This is not
  supported-topology qualification.
- **Still failing here:** the trusted-worker integration test now gets past
  service startup. It then fails with `temporarily_unavailable` delivering to
  the restarted provider service. That's a separate readiness issue, not
  investigated. In the policy integration suite, 12 of 14 pass. One failure
  needs `gnome-keyring`. The other is a pre-existing definition
  re-registration failure (`not_found`), not investigated.
  (2026-12-28: resolved. The test still expected ticket 08's body restore, which
  ticket 30 replaced with non-resurrection. The test and `policies.md` now match.)
