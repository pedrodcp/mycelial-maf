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
