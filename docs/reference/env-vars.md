# Environment variables reference

Configuration comes from env files consumed by Compose. Start from the
examples and never commit filled files:

- `deployments/.env.example` → copy to `deployments/.env` for the base stack.
- `deployments/.env.demo.example` → copy to `deployments/.env.demo` for the
  demo project (or let `make demo-up` create it).
- `deployments/.env.prod.example` → copy to `deployments/.env.prod` for
  production (see `docs/how-to/deploy-production.md` when it lands).

## Base stack (`deployments/.env`)

| Variable | Required | Purpose |
|---|---|---|
| `POSTGRES_PASSWORD` | yes | database password (fail-fast `${VAR:?}` checks in compose; also feeds the pgbouncer userlist generator) |
| `REDIS_PASSWORD` | yes | redis `requirepass` |
| `JWT_SECRET` | yes | JWT signing secret for auth-service (passed as `API_AUTH_JWT_SECRET`); generate via `openssl rand -base64 64` |
| `KAFKA_EXTERNAL_HOST` | no | broker host listener (default `localhost`) |
| `SMS_VERSION` | no | image tag for `ghcr.io/magomed-gadzhiev/msgswitch/*` (default `latest`; local builds use `build:` when the image is absent) |

## Demo (`deployments/.env.demo`)

| Variable | Required | Purpose |
|---|---|---|
| `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `JWT_SECRET` | yes | demo-project values (pre-filled demo defaults in the example) |
| `DEMO_MSG_COUNT` | no | how many history messages `demo_data.sql` inserts (default 75000) |

## Production (`deployments/.env.prod`)

| Variable | Required | Purpose |
|---|---|---|
| `PORTAL_DOMAIN` | yes | FQDN with an A-record to the VM (Let's Encrypt HTTP-01) |
| `API_DOMAIN`, `ADMIN_DOMAIN`, `GRPC_DOMAIN` | yes | gateway TLS subdomains |
| `LETSENCRYPT_EMAIL` | yes | ACME registration |
| `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `JWT_SECRET` | yes | generate via `openssl rand -base64 32/64` |
| `COMPOSE_PROFILES` | recommended | e.g. `monitoring,cms` |
| `ALERTMANAGER_SMTP_*`, `ALERTMANAGER_TO` | for alerts | SMTP relay |
| `GRAFANA_ADMIN_PASSWORD` | with monitoring | bootstrap admin |
| `PG_BACKUP_RETENTION_DAYS` | no | backup pruning (default 7) |
| `CANARY_CLIENT_IDS` | no | client UUIDs allowed right after cutover |
| `PROMETHEUS_ENV` | no | env label on metrics |

The initial production admin is created out-of-band with `cmd/seed-admin`
(`ADMIN_USERNAME`, `ADMIN_EMAIL`, `ADMIN_PASSWORD` ≥ 16 chars, `DATABASE_URL`)
— never committed anywhere.
