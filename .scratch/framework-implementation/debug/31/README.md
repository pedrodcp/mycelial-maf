# Worker return admission timing diagnostic

Temporary real-API prototype, retained for failed-fixture reproducibility only.
It is not qualification and is outside the configured tests directory. It logs
only synthetic request decision/decline and elapsed/cutoff timing. No production
instrumentation was added.

The genuine short/reference/warm-short requests used initial accept/input/complete
windows 15/20/30, 60/60/180 and 15/20/30 seconds. The last was declined. Safe result
reads occurred about 0.25 and 0.46 seconds after the respective short acceptance
cutoffs; the internal declining call was not traced, so the exact internal cause
is not established. One short request was accepted, ruling out a universal static
minimum-duration rejection. The intentionally strict all-accepted assertion fails.

The expiry regression now creates its request with initial windows 30/35/45 and
waits the original job completeBy. It never renews an accepted deadline or content
permission. The final expiry case passed. Exact failed diagnostic artifacts and
configuration are recorded separately in evidence/31/qualification.json.

The prototype was formatted and documented after its diagnostic run; the exact
run version is preserved in checkpoint `07df76d`. Formatting is not a rerun or
new qualification.
