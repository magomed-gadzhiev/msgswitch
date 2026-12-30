# Admin API reference (HTTP)

The admin gateway serves `/admin/v1` on port 8081 (HAProxy). It is the
backend of the staff console: client management, providers, routes,
billing, analytics. The complete hand-written reference is in the legacy
docs (`docs/legacy/ru/api/admin-gateway.md`); this page maps the surface.

Authentication: staff sessions/keys issued through the auth service —
client API keys are rejected (`WRONG_ROLE`).

## Resource groups

| Group | Operations |
|---|---|
| Clients | create / list / get / update / delete |
| Providers | create / list / get / update / delete / health |
| Routes | create / list / get / update / delete |
| Analytics | statistics, report generation, realtime metrics |
| Billing | transactions, accounts, account top-up |

Each group follows the same shape: `POST /admin/v1/<resource>` to create,
`GET /admin/v1/<resource>` (list, paginated), `GET /admin/v1/<resource>/{id}`,
`PUT /admin/v1/<resource>/{id}`, `DELETE /admin/v1/<resource>/{id}`.

Errors use the same stable JSON code shape as the client API; rate limiting
applies per credential.

For the authoritative request/response schemas see the legacy reference
above (the endpoint set there matches `cmd/admin-gateway` as of v0.1.x) and
the admin handlers under `internal/gateway/admin/`.
