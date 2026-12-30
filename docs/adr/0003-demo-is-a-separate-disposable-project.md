# ADR-0003: The demo is a separate disposable Compose project

- Status: accepted
- Date: 2026-12-30
- Deciders: maintainer with the OSS-friendliness grill session

## Context

The repository ships demo fixtures (75k messages, campaigns, billing
history, demo logins) that make an evaluation meaningful. The original
loader applied them **to whatever database was configured**, overwrote the
portal admin's password, flushed Redis, and had no guard against pointing
it at a production database. A public demo stand was also a possible future
need, which requires a clean reset story.

Primary-source patterns reviewed: Keycloak (`start-dev` mode +
`--import-realm` idempotent import), Odoo (demo data chosen at database
creation), Compose profiles and project isolation, `up --wait`.

## Decision

1. The demo runs as a **separate Compose project** (`sms-demo`) with its own
   volumes and network, entry ports 28080–28083. It can never touch another
   stack's data because it shares nothing but images.
2. Loading fixtures requires an **explicit target** (`SMS_DEMO_TARGET=demo`
   or `=stand`) and writes a `demo_meta` marker into the database; the
   loader refuses unmarked databases.
3. The loader is **restart-safe**: an already-marked database skips seeding
   (like Keycloak's `--import-realm`).
4. `make demo-down` deletes the project completely (containers, network,
   volumes) — a reset is `down -v; up`.
5. Demo credentials live only inside the demo project's database; the
   classic "stand" target keeps its documented behaviour (admin password
   becomes `Admin123!`), guarded by the explicit opt-in.

## Consequences

- No demo data can leak into a real stand by accident; the risk moves to
  explicitly choosing the `stand` target.
- `container_name` had to be removed from all services (Docker-global
  names would collide across projects).
- The demo and the base stack cannot run simultaneously on identical host
  ports; the demo uses the 2808x range.
- A future public demo stand reuses exactly this machinery: boot it, reset
  it with `demo-down`, and keep rate-limiting outside the demo stack.
