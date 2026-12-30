---
title: "Error Codes"
order: 4
---

# Error Codes

Errors are returned as JSON with an HTTP status and a stable machine code:

```json
{"error": {"code": "INVALID_TOKEN", "message": "Invalid or expired token"}}
```

| HTTP | Code | Meaning |
|---|---|---|
| 401 | `MISSING_CREDENTIALS` | neither `Authorization: Bearer` nor `X-API-Key` was provided |
| 401 | `INVALID_AUTH_HEADER` | `Authorization` present but not `Bearer <token>` |
| 401 | `INVALID_TOKEN` | the key or token is unknown, expired or revoked |
| 403 | `USER_INACTIVE` | the account is deactivated |
| 403 | `WRONG_ROLE` | the credential is not a client credential (e.g. staff account) |
| 400 | `BATCH_TOO_LARGE` | the batch exceeds the configured size limit |
| 500 | `AUTH_ERROR` | malformed auth data from the auth service (contact the operator) |

Gateway availability probes (no auth): `GET /health`, `GET /health/live`,
`GET /health/ready`; Prometheus metrics at `GET /metrics`.

The full machine-readable API contract lives in
`api/openapi/openapi.yaml` in the repository.
