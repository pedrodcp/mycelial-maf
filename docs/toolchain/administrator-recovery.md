# Recover the only network administrator

Ticket: [53 — Recover sole-administrator access offline](../../.scratch/framework-implementation/issues/53-sole-admin-recovery.md).

A network has exactly one administrator. Use this procedure when that person has no access
any more, or when another person can use that access. It is like a new lock on a door: the
old key stops first, then exactly one new key works.

Do not use it when the issuer can repair the sign-in of the same person, for example with a
new second factor. Then the network needs no change. End the old sessions at the issuer.

## What you need

- The migrator login of the network database, and the settings file of the network. These
  files prove that you are the operator. The service itself cannot do this procedure.
- A new person in the same issuer, with a second factor. The network refuses each principal
  and each subject that it already knows, also the old administrator.
- A computer with a browser that can reach the issuer and the database.

Write the [sign-in profile](human-login.md) of the new person: `kind` is `network_admin`,
`principal_id` is a new random UUID, and `scopes` is exactly `openid`,
`network:membership:admin` and `network:membership:verify`. The issuer, its key address and
the audience must be the same as in the settings of the network.

## Steps

1. **Repair the issuer first.** If the access is stolen, disable the old account and end its
   sessions there. Then check the new sign-in: `mycelial auth login --profile new-admin.json`,
   and `mycelial auth logout --profile new-admin.json`.
2. **Stop the network service.** Agents continue their local work, but new exchanges wait.
3. **Look at the present state.**

   ```sh
   mycelial administrator status --migrator migrator.toml
   ```

4. **Recover.** The new person signs in with the browser that opens.

   ```sh
   mycelial administrator recover --migrator migrator.toml --config network.toml --lost-administrator-id 00000000-0000-4000-8000-000000000310 --profile new-admin.json --reason lost
   ```

   `--reason` is `lost` or `compromised`.
5. **Start the network service.** Send the new profile to the new person.
6. **Look at the members** with `mycelial network members`. After a stolen access, suspend each
   member that the old administrator approved wrongly. The recovery keeps all memberships.
7. **Make a new [backup](backups.md).** An older one still names the old administrator.

## What the command does

| Part | Effect |
| --- | --- |
| Fence | Disables the old administrator and adds 1 to the authority revision. This is stored before the sign-in |
| Sign-in | Accepts only the named new person, with the second factor used in the last five minutes. It keeps no session |
| Restore | Registers the new person, gives this person the authority, and adds 1 to the revision again |

- Between fence and restore the network has no administrator, and the service refuses to start.
- After a failure, run the same command again. You can name another new person. You cannot go
  back to the old administrator.
- Two operators cannot do this at the same time. It also excludes a schema migration.
- `administrator status` shows each change: revision, action, principal, reason, database login
  and time. The database refuses a change of this history, and a backup carries it.
- The old sessions stop because each request needs the enabled, present administrator. An
  exact repeat of an old command is refused too.

| Code | Meaning |
| --- | --- |
| `administrator_service_connected` | The service still uses the database |
| `administrator_changed` | The named administrator is not the present one |
| `replacement_already_known` | The network already knows this principal or subject, or revoked its client |
| `invalid_replacement_administrator` | The profile does not agree with the settings of the network |
| `administrator_sign_in_too_old` | The last use of the second factor is too long ago |
| `administrator_state_unknown` | The administrator was disabled in another way; look at the database first |
| `migration_in_progress` | Another operator job has the lock |

## Limits

- The person with the migrator login has full control of the database. Protect this file.
- The command does not change the issuer. Its accounts, sessions and keys are its operator's work.
- A shared client stays valid for other persons. If a client or a key is stolen, revoke it also;
  see [live authority](live-authority.md).

Evidence: [53-validation.md](../../.scratch/framework-implementation/53-validation.md).
