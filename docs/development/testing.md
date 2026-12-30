# Testing guide

How the test tiers work and what each needs. The tiers are enforced by
build tags and mirrored by CI (`.github/workflows/ci.yml`).

## Tiers

| Tier | Tag | Location | Needs |
|---|---|---|---|
| unit (short) | — (run with `-short`) | next to the code | nothing |
| integration | `integration` | `test/integration/` | postgres |
| functional | `functional` | `test/functional/` | postgres, redis, kafka |
| e2e | — (Playwright) | `e2e/` | full stack + `e2e/.env.e2e` |
| load | `load` | `test/load/` | a running stack (see its README in `docs/legacy/ru/test/`) |

## Unit tests

```bash
make test          # go test ./... -short
```

Tests that touch external systems must degrade gracefully: helpers like
`skipIfNoDB` skip the test when the dependency is absent — that is what
makes `-short` runnable everywhere.

## Integration tier

```bash
make test-integration
# TEST_DATABASE_URL / TEST_REDIS_URL / TEST_PORTAL_URL come from
# deployments/.env (Makefile reads them for you)
```

- Uses a single DSN convention (`postgres://…`, `default_query_exec_mode=simple_protocol`).
- Portal registration tests **skip** when the portal gateway is not
  reachable at `TEST_PORTAL_URL` — that degradation is intentional and
  documented in the test source.
- The database must have current-month partitions for `messages` /
  `click_events`; helpers `ensureMonthlyPartition` /
  `ensureClickEventsPartition` create them on demand.

## Functional tier

```bash
make test-functional
# TEST_DB_HOST/PORT/USER/PASSWORD/NAME + TEST_REDIS_ADDR from deployments/.env
```

Brings real flows against postgres/redis/kafka (auth, billing, campaigns,
contacts, templates, webhooks, tarification…). Tests seed their own rows
and clean up; partition helpers apply here too.

## E2E (Playwright)

```bash
make test-e2e
```

- `BASE_URL` targets the portal UI (default `http://localhost:8083`; the
  demo stack serves it at `http://localhost:28083`).
- Copy `e2e/.env.e2e.example` to `e2e/.env.e2e` and fill the user
  credentials (`TEST_ADMIN_*`, `TEST_USER_*`, `TEST_RESELLER_*` — the demo
  logins work against the demo stack).
- Specs create their own entities through the UI/API and assert on them;
  `global-setup.ts` only logs in and saves storage states, it seeds nothing.
- Page objects live in `e2e/pages/`, helpers (`api.ts` drives the portal
  API with CSRF) in `e2e/helpers/`.

## Load tests

`test/load/` contains Go load tests (`-tags=load`), k6 scripts and the demo
fixtures. See the load README (currently the unmaintained Russian one under
`docs/legacy/ru/test/load/`) — a maintained rewrite is pending; the
`make demo-seed` flow and the SIMULATOR provider section of
`demo_data.sql` are the current, correct entry points.

## Migrations in tests

CI applies all migrations linearly with a plain psql loop (fresh database)
— which is exactly what a fresh install does; there is no skip list. For a
hand-run environment prefer `make migrate`.
