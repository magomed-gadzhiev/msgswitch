---
title: "Authentication"
order: 2
---

# Authentication

## Client API — API keys

Every `/api/v1/*` request is authenticated with an API key:

```bash
curl -H "X-API-Key: YOUR_API_KEY" $BASE/api/v1/sms/history?limit=10
```

- Keys are created in the portal (**Интеграции → API-ключи**) and are shown
  in full exactly once.
- A key belongs to your user and inherits your client (tenant); messages
  you send are billed to that client's account.
- Scopes (`messages:send`, `messages:read`, `messages:delete`) restrict what
  a key may do.
- `Authorization: Bearer <jwt>` is also accepted for portal sessions.

## Portal — sessions

The portal itself uses cookie sessions (login via `/portal/v1/auth/login`
with `{"email": "…", "password": "…"}`); CSRF protection applies to
state-changing portal requests.

## Keep keys secret

Never put API keys in client-side code, repositories, or screenshots. If a
key leaks, revoke it under **Интеграции → API-ключи** and create a new one.
