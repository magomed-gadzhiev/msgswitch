# Security Policy

## Reporting a vulnerability

Please do **not** open a public issue for a suspected vulnerability.

Use GitHub's **private vulnerability reporting** on this repository
(Security tab → "Report a vulnerability") — it is the structured, private
channel and keeps the report out of public view until a fix ships. Include:

- affected component or endpoint;
- reproduction steps;
- expected impact;
- a suggested fix, if known.

If private reporting is unavailable for some reason, open a
[Discussion](https://github.com/magomed-gadzhiev/msgswitch/discussions)
with no exploit details and the maintainers will move to a private thread.

Reports are acknowledged as soon as practical and coordinated fixes ship
before public disclosure.

## Supported versions

| Version | Supported |
|---|---|
| 0.1.x | yes (security fixes) |
| < 0.1 | no |

The project is pre-1.0: only the latest minor series receives security
fixes; upgrade to the newest release.

## Secret handling

Never commit real credentials, tokens, private keys, domains, production
IPs, or provider account details — in code, docs, fixtures, logs, or
screenshots. Use the example files as templates and provide real values via
environment variables or a secret manager. The Compose files fail fast on
missing secrets (`${VAR:?}`) instead of shipping defaults; keep it that way.

### Committed provider credentials (migration 000076)

Real I-Digital provider credentials were committed in migration
`000076_add_idigital_provider.up.sql` (pre-2026-12-30 history). The file now
seeds inert placeholders (`idigital-rotated` /
`REDACTED-rotate-with-provider`), but the values remain in git history.
Rotation with the upstream provider is a human action and has to be done out
of band.

- Fresh installs now get the inert placeholders.
- Stands that already applied migration 000076 keep the real credentials in
  their `providers` table: golang-migrate stores no migration checksums
  (`schema_migrations` holds only `version` and `dirty`), so editing an
  already-applied migration is invisible to it — plain `migrate up` is a
  silent no-op there. Neutralize the row manually (e.g. `UPDATE providers
  SET system_id = 'idigital-rotated', password = 'REDACTED-rotate-with-provider'
  WHERE name = 'Provider-I-Digital';`) or re-provision the stand.
  `golang-migrate force` is only for genuine dirty states after a failed
  migration run — it is not the remedy here.
