# How to deploy to production

A goal-oriented guide for putting msgswitch on a server. Assumes a single
host with Docker and the Compose plugin (≥ 2.24), and DNS records you
control.

## Before you start

- **DNS**: A/AAAA records for `PORTAL_DOMAIN` and the gateway subdomains
  (`API_DOMAIN`, `ADMIN_DOMAIN`, `GRPC_DOMAIN`) must point at the host
  **before** the first start — Caddy obtains Let's Encrypt certificates via
  HTTP-01 and hangs in an ACME loop without them.
  Verify: `dig +short api.$PORTAL_DOMAIN`.
- **Ports**: 80/443 free on the host; the stack also binds loopback-only
  ports for debugging (see [../reference/ports.md](../reference/ports.md)).
- **Sizing**: the core stack (postgres, kafka, redis, pgbouncer, ~20 Go
  services, 2× the duplicated gateways) is comfortable in 8 GB RAM / 4 vCPU.
  Add ~1.5 GB with the `monitoring` profile.

## 1. Get the code and configure

```bash
git clone https://github.com/magomed-gadzhiev/msgswitch.git /opt/sms && cd /opt/sms
cp deployments/.env.prod.example deployments/.env.prod
chmod 600 deployments/.env.prod
```

Fill `deployments/.env.prod` — every `__GENERATE__` is a required secret
(`openssl rand -base64 32` or `64` for `JWT_SECRET`):

- domains + Let's Encrypt email;
- `POSTGRES_PASSWORD`, `REDIS_PASSWORD`, `JWT_SECRET`;
- `COMPOSE_PROFILES=monitoring,cms` if you want the monitoring stack and
  Directus CMS.

Verify you did not commit it: `git check-ignore deployments/.env.prod`.

## 2. Start the stack

```bash
docker compose -f deployments/docker-compose.yml -f deployments/docker-compose.prod.yml \
  --env-file deployments/.env.prod up -d --wait
```

The prod overlay removes host port publishes (everything goes through
Caddy's TLS front), starts Caddy on 80/443, and keeps the observability
stack internal. `--wait` returns only when every service passes its
healthcheck.

## 3. Migrate and create the first admin

```bash
COMPOSE_PROJECT=deployments ENV_FILE=deployments/.env.prod bash scripts/migrate.sh up
```

Then create the admin **out of band** (the password never goes into env
files or git):

```bash
docker compose -f deployments/docker-compose.yml -f deployments/docker-compose.prod.yml \
  --env-file deployments/.env.prod exec -it auth-service sh -c \
  'DATABASE_URL=postgres://smpp:'"$POSTGRES_PASSWORD"'@postgres:5432/smpp_db?sslmode=disable \
   ADMIN_USERNAME=admin ADMIN_EMAIL=you@example.com ADMIN_PASSWORD=<16+ chars> /seed-admin 2>/dev/null || true'
```

> `seed-admin` ships as its own binary in release images; the exact
> invocation may differ per packaging — the contract is the env vars
> (`DATABASE_URL`, `ADMIN_USERNAME`, `ADMIN_EMAIL`, `ADMIN_PASSWORD` ≥ 16
> chars) and idempotency (it skips when the user exists). Alternatively run
> it from a checkout: `go run ./cmd/seed-admin`.

Log into the portal via Caddy (`https://$PORTAL_DOMAIN`) with those
credentials, then change the password.

## 4. Upgrade and rollback

`scripts/deploy-prod.sh` automates the routine: pre-deploy
`pg_basebackup` snapshot to `/var/backups/sms-pg`, checkout of the target
ref (default `origin/main`), migrations via `scripts/migrate.sh`, image
pull + `up -d`, health check, and a code-only auto-rollback on failure.

```bash
SMS_DIR=/opt/sms ./scripts/deploy-prod.sh                 # full deploy
SMS_DIR=/opt/sms ./scripts/deploy-prod.sh --service portal-gateway
SMS_DIR=/opt/sms ./scripts/rollback-prod.sh <prev-ref>    # code-only rollback
SMS_DIR=/opt/sms ./scripts/rollback-prod.sh <prev-ref> <snapshot-dir>  # + DB restore (DESTRUCTIVE, asks confirmation)
```

Migrations are never auto-rolled-back; restore the pre-deploy snapshot if a
migration must be undone.

## 5. Backups and restore verification

- `scripts/backup-pg-daily.sh` — daily `pg_basebackup` to
  `/var/backups/sms-pg`, retention via `PG_BACKUP_RETENTION_DAYS`. Wire it
  into cron on the host.
- `scripts/restore-test.sh` — weekly restore of the latest snapshot into an
  isolated throwaway postgres; verifies critical tables are non-empty.
  Wire it into cron too; a backup that has never been restored is a hope,
  not a backup.
- `scripts/smoke-prod.sh` — post-deploy smoke checks (set
  `PORTAL_DOMAIN`/`ADMIN_EMAIL`/`ADMIN_PASSWORD` for the run).

## Checklist

- [ ] DNS resolves for all four domains
- [ ] `deployments/.env.prod` filled, `chmod 600`, git-ignored
- [ ] `up -d --wait` green (all healthchecks)
- [ ] `scripts/migrate.sh up` — "no change" on the second run
- [ ] admin created out-of-band, first login OK, password changed
- [ ] daily backup cron + weekly restore-test cron wired
- [ ] `scripts/healthcheck.sh` passes
