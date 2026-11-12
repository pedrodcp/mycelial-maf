# Local control backup jobs

The installed operator CLI creates encrypted, owner-signed control backups through
a dedicated read-only PostgreSQL exporter. Agent runtime and worker credentials
must not receive the exporter password or backup signing key. Provision each
exporter separately using
`mycelial.services.backup_exporter_operator.provision_backup_exporter` with an
explicit database operator connection; do not reuse the agent runtime database
role. Job profiles support agent and network authorities.

The operator installs the frozen package at `/opt/mycelial/.venv`, provisions
maintained age **v1.3.2** outside backup storage, and creates the dedicated
`mycelial-backup` system account before installing the service. For a Linux host
using `useradd`, the explicit provisioning commands are:

```sh
sudo useradd --system --user-group --home-dir /nonexistent --shell /usr/sbin/nologin mycelial-backup
sudo install -d -m 0700 -o mycelial-backup -g mycelial-backup /etc/mycelial/backup-jobs
sudo install -d -m 0700 -o mycelial-backup -g mycelial-backup /etc/mycelial/backup-keys
sudo install -d -m 0700 -o mycelial-backup -g mycelial-backup /var/lib/mycelial/backups
```

Provision protected owner keys, the independent signer registry, database TLS CA,
exporter password, and build lock outside `/var/lib/mycelial/backups`. Keep the age
recipient's private decryption identity separately; creation needs only its public
recipient. The signing file contains a base64-encoded raw 32-byte Ed25519 private
key. The signer registry independently binds its public key to the exact authority
and key ID. Protect secrets as mode 0600 files owned by `mycelial-backup`; do not
place them in source control, command arguments, journal output, or worker mounts.
The service hides home directories and mounts configuration read-only, so use
operator-managed paths under `/etc/mycelial/backup-keys` rather than home paths.

Write one mode 0600 TOML profile per authority under `/etc/mycelial/backup-jobs`,
owned by `mycelial-backup`. All profiles must reference the same host backup pool;
the round rejects duplicate authorities, symlinks, unprotected files, and more
than 128 registrations before exporting. This template deliberately requires
replacement of every angle-bracket placeholder before use. There is no default
configuration lifetime: the owner must select an explicit positive integer
number of seconds, consistent with the live configuration policy.

```toml
version = 1
age_binary = "/opt/mycelial/bin/age"
recipients = ["<OWNER_AGE_PUBLIC_RECIPIENT>"]
signing_key_file = "/etc/mycelial/backup-keys/signing.key"
signing_key_id = "<REGISTERED_OWNER_SIGNING_KEY_ID>"
lock_file = "/opt/mycelial/uv.lock"

[backup]
version = 1
directory = "/var/lib/mycelial/backups"
authority_kind = "agent"
authority_id = "<AGENT_UUID>"
trusted_signers_file = "/etc/mycelial/backup-keys/trusted-signers.json"
configuration_retention_seconds = <OWNER_APPROVED_SECONDS>

[backup.configuration_database]
host = "<TLS_VERIFIED_DATABASE_HOST>"
port = 5432
name = "<DATABASE_NAME>"
role = "<DEDICATED_READ_ONLY_EXPORTER_ROLE>"
password_file = "/etc/mycelial/backup-keys/exporter.password"
ca_file = "/etc/mycelial/backup-keys/database-ca.pem"
```

For a network profile, set `authority_kind = "network"`, use its network UUID,
and add `network_backup_profile` in the `[backup]` table. That path selects a
protected JSON profile outside the archive pool:

```json
{
  "version": 1,
  "networkId": "<NETWORK_UUID>",
  "principalId": "<SEPARATE_BACKUP_PRINCIPAL_UUID>",
  "issuer": "<REGISTERED_NETWORK_ISSUER>",
  "clientId": "<SEPARATE_BACKUP_OAUTH_CLIENT>",
  "tokenEndpoint": "<REGISTERED_HTTPS_TOKEN_ENDPOINT>",
  "assertionKeyFile": "/etc/mycelial/backup-keys/network-backup-assertion.jwk",
  "proofKeyFile": "/etc/mycelial/backup-keys/network-backup-proof.jwk",
  "caFile": "/etc/mycelial/backup-keys/network-ca.pem"
}
```

Provision a distinct network-service identity with exactly
`network:configuration:claim` in the protected registries. Each source owner must
explicitly register that recipient through the operator SDK
`register_configuration_recipient` and permit the exact configuration backup in
the owner's policy. Registration supplies no copy permission. The network's
primary service remains the publication identity; its credentials cannot replace
the backup identity. Keep both identities separate from the read-only exporter.
The operator also pins each source's HTTPS control origin through
`register_membership_receiver`; advertisements and archive objects cannot select it.

Every network archive obtains current permission from each included original
owner. Verification rechecks source and receiver retention metadata without
claiming another copy. Missing or unknown provenance blocks use; original clocks
and committed shorter bounds survive body removal and later policy increases.
Unsetting a policy or leaving a profile out of sync does not extend a recorded
deadline. Verification continues to deny use; cleanup can still authenticate the
known expiry without granting content access or inventing a replacement lifetime.

When an owner requires approval, `backup create` returns the fixed
`backup_approval_required` failure. Status reports `pending_approval`,
`rpoMet: false`, and a small `pendingBackup` summary containing the backup UUID
and pending approval count. The protected job journal saves that archive's
identity before contacting any source. Grant the exact source-owner approvals,
then repeat the same command: a new process resumes the same archive and copy
actions. A later archive has a different backup UUID and needs fresh consent.

Changed provenance or an expired intent blocks resumption. To intentionally
discard that attempt, run `backup abandon --config PROFILE --backup-id UUID`.
Abandonment clears only the matching journal intent; it does not delete any
archive or uncertain partial object. The next creation obtains a new identity
and new owner decisions. A completed archive left by an interrupted process is
authenticated and recovered under its existing UUID instead of being copied again.

Check one authority and then the complete host registration set explicitly:

```sh
sudo -u mycelial-backup /opt/mycelial/.venv/bin/python -I -B -m mycelial backup create --config /etc/mycelial/backup-jobs/agent.toml
sudo -u mycelial-backup /opt/mycelial/.venv/bin/python -I -B -m mycelial backup status --config /etc/mycelial/backup-jobs/agent.toml
sudo -u mycelial-backup /opt/mycelial/.venv/bin/python -I -B -m mycelial backup run --profiles-dir /etc/mycelial/backup-jobs
```

`backup verify --config PROFILE --backup-id UUID` accepts the same job profile.
The host round runs registrations sequentially and returns finite attempted,
succeeded and failed counts, with a nonzero exit on any failure. Per-authority
status records survive process restarts. `rpoMet` means the latest attempt
succeeded and its currently authenticated capture watermark is at most one hour
old and unexpired. A failed or interrupted newer attempt reports false even when
an older copy still authenticates. This is operational freshness, not a measured
reference-host RPO/RTO or release qualification result.

Install one host service and timer, rather than one timer per authority:

```sh
sudo install -m 0644 deploy/mycelial-backup.service deploy/mycelial-backup.timer /etc/systemd/system/
sudo systemd-analyze verify /etc/systemd/system/mycelial-backup.service /etc/systemd/system/mycelial-backup.timer
systemd-analyze calendar hourly
sudo systemctl daemon-reload
sudo systemctl enable --now mycelial-backup.timer
systemctl list-timers mycelial-backup.timer
journalctl -u mycelial-backup.service
```

The hourly calendar timer catches a missed activation after downtime. Systemd
does not start another instance of the same active service; a separate host lock
also excludes overlapping manual rounds. The oneshot service has a 3500-second
start timeout and terminates the whole service control group on timeout, with a
15-second stop grace. An interrupted job leaves durable unfinished intent and
cannot report success. Inspect the journal, the service result, and per-authority
status after failures. No hourly completion rate is guaranteed by this schedule.

The shared host pool has a 20 GiB encrypted-storage ceiling; seven days is a
maximum archive lifetime, shortened by included content, rather than a promise
to retain every hourly export. Rotation preserves the latest permitted verified
copy and reserves room for the next export. Off-host destinations, payloads and
WAL are not enabled by these local profiles. Restore eligibility and recovery
drills remain separate gates.

An upgrade does not give legacy configuration a new collection time. Bodies with
unknown original bounds remain quarantined. Select explicit retention settings,
then register a new owner-approved definition version and activate it through the
existing owner controls. Reusing an expired or quarantined reference cannot
rehydrate its body. Preserve the retained IDs, original clocks and stopping or
accounting evidence while replacing configuration.
