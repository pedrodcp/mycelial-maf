# Ticket 41 slice 1 review

Fixed point `829cf69` (develop) against `9e2675a`; independent Standards and Spec sub-agents.

## Standards (no hard violations; judgement calls)

- Docstring did not state the capture refusal → **fixed** (docstring documents it).
- Comment described change history → **fixed** (describes current behaviour).
- No test for validation ordering under capture → **fixed** (`invalid_request` case added).
- Tracker reference in user docs → **fixed**; docs also note result export's earlier code.
- Overlapping guards: `result_export` refuses first with `received_capture_unavailable` → **left as is**; changing an existing fault code is outside this slice. Revisit when D6 capture lands.
- Repeated `recovery_journal_profile is not None` checks across modules (Shotgun Surgery) → **deferred**; consolidate as capture families land.

## Spec (guard correct; no overclaiming)

- Evidence linked a gitignored log → **fixed** (`native-quality.log.raw.gz`).
- Unit-level seam for the profiled branch not stated → **fixed** in evidence README.
- D6 overstated exposure → **fixed** (direct `OriginStore` seam only).
- D16 listed `checkpoint` (already R7) and `broker_result` (a `broker_action` binding) → **fixed**.
- `acceptance` marker: defined as contributing, not whole-gate evidence → no change.

# Ticket 41 D6 review

Fixed point `a875c8a` against `531b8ce`; independent Standards and Spec sub-agents.

## Standards (no hard violations; security checks pass)

- Raw `KeyError` on malformed retained provenance → **fixed** (typed 409, red/green).
- Missing docstrings (`_Relay`, `_relay`, `_publish`), unclear `prior` name → **fixed**.
- No native validator tests → **added** (4 unit tests).
- Duplicated task-provenance read with legacy path, long `register`, data clumps, cross-module private helpers, union/tuple Shotgun Surgery, 63/64 magic bounds → **deferred**. These mirror the reviewed derived family. Consolidate as later rows land.
- Generic `RpcRequest` reserve versus a derived-style signed envelope → kept. This follows the newer task-acceptance and worker pattern.

## Spec

- **Fail-open after enrollment with the profile removed** → **fixed** (red/green).
- Concurrent conflicting use, expiry during custody outage, non-owner, retry after interrupted publication → **added**.
- `knowledge.py` and `received_results.py` direct reads → no bypass: they read metadata only, or go through the guarded `load`.
- Source limit 64 (outer) versus 63 (capture) → left. The capture path refuses with a typed 400.
- Restore never reconstructs task-derived rows, and nothing overclaims → confirmed.
- Open: the unprofiled work-retention regression (see evidence README).
