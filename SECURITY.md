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
