# Client API reference (HTTP)

The client gateway serves `/api/v1` on port 8080 (demo stack: 28080).
Authentication: `X-API-Key` or `Authorization: Bearer` (see the in-portal
docs or `api/openapi/openapi.yaml` for the machine-readable contract).

## Send one message

```http
POST /api/v1/sms/send
X-API-Key: <key>
Content-Type: application/json

{"source": "MyCompany", "destination": "79001234567", "text": "Your code: 1234"}
```

- `source` — sender name or number, ≤ 21 chars.
- `destination` — international format, ≤ 21 chars.
- `text` — ≤ 1600 chars; mutually exclusive with `template_id`.
- Optional `scheduled_at` schedules the send.

Response `200`:

```json
{"message_id": "b48f955f-…", "status": "queued", "segment_count": 1, "created_at": "…"}
```

The charge (`segment_count × price`) is applied idempotently at submission.

## Batch send

`POST /api/v1/sms/batch` with `{"messages": [ …same payloads… ]}`.
Oversized batches → `400 BATCH_TOO_LARGE`.

## Status and history

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/sms/status/{message_id}` | delivery status of one message |
| `GET /api/v1/sms/{message_id}` | full message record |
| `GET /api/v1/sms/history?limit=20` | your message history |
| `GET /api/v1/sms/scheduled` | scheduled, not-yet-sent messages |

Message statuses: `pending → queued → sent → delivered | failed | expired |
rejected` (plus `scheduled`/`cancelled`); provider delivery receipts move a
message to its terminal status automatically.

## Account

| Endpoint | Purpose |
|---|---|
| `GET /api/v1/account/balance` | current balance and credit info |
| `GET /api/v1/account/stats` | your send statistics |

## Errors

Stable JSON codes (`INVALID_TOKEN`, `MISSING_CREDENTIALS`,
`WRONG_ROLE`, `BATCH_TOO_LARGE`, …) — see the Error Codes page in the
portal or the gateway middleware source.

## SMPP

See [smpp.md](smpp.md) for client SMPP sessions (binds, enquire links, DLR
delivery).
