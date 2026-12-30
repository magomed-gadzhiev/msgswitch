# Ports reference

Host ports published by the default Compose stack
(`deployments/docker-compose.yml`). The demo project re-publishes the four
entry ports as **28080–28083** (see
[deployments/docker-compose.demo.yml](../../deployments/docker-compose.demo.yml));
the `ha`/`monitoring`/`cms`/`dev` profiles add their own.

## Entry points

| Host port | Service | What |
|---|---|---|
| 8080 | haproxy → client-gateway | client HTTP API `/api/v1` |
| 8081 | haproxy → admin-gateway | admin HTTP API `/admin/v1` |
| 8082 | haproxy → portal-gateway | portal API `/portal/v1` |
| 8083 | haproxy → portal-frontend | portal UI (React SPA) |
| 9090 | haproxy → client-gateway | client gRPC |
| 19095 | haproxy → admin-gateway | admin gRPC |
| 2775 | smpp-gateway | SMPP sessions (clients) |
| 8404 | haproxy | HAProxy stats (read-only) |

## Data plane

| Host port | Service | Notes |
|---|---|---|
| 5432 | postgres | PostgreSQL 15 |
| 6432 | pgbouncer | transaction pooling (pipeline stages) |
| 6379 | redis | bound to 127.0.0.1 |
| 9092 | kafka | broker (host listener) |
| 2134 | dlr-delivery | delivery-receipt delivery |

## Monitoring (`--profile monitoring`)

| Host port | Service |
|---|---|
| 9091 | prometheus |
| 3001 | grafana |
| 3100 | loki |

## Everything else

Each domain service also publishes gRPC (9101–9110, 9092–9099, 5012, 5013,
50060) and metrics ports (2112–2132); these are internal wiring surfaces,
normally reached via the Compose network only. `link-service` publishes
9103/8085; directus (profile `cms`) publishes 8055.

If two stacks must coexist on one host (e.g. a stand plus the demo), only
the four demo entry ports are guaranteed conflict-free — every other
publish is owned by the base file, which is why the demo project resets
them.
