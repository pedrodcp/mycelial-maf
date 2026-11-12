# Ticket 30 first slices

This is an implementation checkpoint, not completion of ticket 30. The exporter,
archive creation/rotation/scheduling and dedicated network configuration flow are
still pending.

User-approved seams are the durable installed compatibility harness and owner/
operator API, SDK and CLI. First tests reached genuine missing-expiry and missing
CLI-command reds. The owner definition slice records first server collection and
original/effective ceilings; missing legacy clocks remain quarantined. The verifier
checks canonical detached owner signature, independent signer custody, streamed
ciphertext digest and expiry. It does not assert restore safety or RPO.

Independent first-slice reviews found: NULL→configured transitions could skip a
retention floor; file-only local changes could be reversed; and expiry could pass
during hashing. Regressions reproduced the actual defects before corrections.
The committed operator period is authoritative: a lower service-file value blocks
fresh use with configuration_policy_sync_required until privileged synchronization
pins the decrease. No write-on-read or runtime UPDATE grant is introduced.

A public SDK review additionally found that directly constructed settings bypassed
the loader's independent-registry location check. Its genuine red is preserved;
loader and verifier now share validation at entry.

Installed verification: 8 native CLI/SDK cases pass in 10.69 seconds; 4 real Linux
configuration cases pass in 49.31 seconds. The latter cover original expiry,
non-rehydration, NULL transitions and synchronization followed by non-resurrection.
Targeted Ruff and mypy checks pass. Full suite and final two-axis review remain
required at ticket completion. Nonempty configuration bindings deliberately fail
closed until the exporter/current-source policy integration is implemented.
