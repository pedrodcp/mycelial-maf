# Ticket 25 validation observations

- The initial native tracer failed at collection with `ModuleNotFoundError` for
  the new knowledge module. After implementation, both focused native cases pass.
- The first Linux cohort passed 13 cases. Inspection then identified that missing
  correction content could revive older superseded evidence. The implementation
  now retains supersession independently of replacement content, and missing
  selected evidence blocks use. The expanded 15-case cohort passes, including a
  real planning adapter which blocks on missing/conflicting knowledge and resumes
  after explicit trusted correction. The final cohort also exercises CLI show
  delegation through the authenticated SDK.
- Initial full-quality attempts on native/Linux stopped at the document link
  checker because the new knowledge guide linked to `25-pr.md` before that
  evidence file existed. No pytest suite ran in those attempts. The evidence
  document was added and full quality rerun; the original logs are retained as
  `native-quality-pre-evidence.log` and `25-linux-quality-pre-evidence.log`.
- The real planning compatibility fixture explicitly activates a ten-second
  planning window on the existing small Linux VM before goal admission. This is
  not evidence for default two-second planning performance. Original policy and
  disclosure regressions use their existing fixture configuration.
- No new runtime dependency, lock update, advisory audit, paid infrastructure,
  hosted Actions, or production deployment was used.
- The native build warns that the uv cache is inside the source tree. Inspection
  of the actual source archive (814 entries) confirms `.runtime`, `.venv` and
  `.git` directories are excluded; no cache or runtime state enters the artifact.
