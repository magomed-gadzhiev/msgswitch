---
title: "Send SMS"
order: 3
---

# Send SMS

## Single message

```bash
POST /api/v1/sms/send
```

```json
{
  "source": "MyCompany",
  "destination": "79001234567",
  "text": "Your verification code: 1234"
}
```

| Field | Required | Notes |
|---|---|---|
| `source` | yes | sender name or number (≤ 21 chars); unregistered names may be substituted by the router |
| `destination` | yes | subscriber number in international format (≤ 21 chars) |
| `text` | yes* | message body (≤ 1600 chars); *required unless `template_id` is used — the two are mutually exclusive |
| `template_id`, `variables` | no | send from an approved template (in development — returns 400) |
| `scheduled_at` | no | schedule instead of immediate send |

Response:

```json
{"message_id": "b48f955f-…", "status": "queued", "segment_count": 1, "created_at": "…"}
```

Billing charges `segment_count × price` to your account at submission.

## Batch send

```bash
POST /api/v1/sms/batch
```

```json
{
  "messages": [
    {"source": "MyCompany", "destination": "79001234567", "text": "Hello"},
    {"source": "MyCompany", "destination": "79091234567", "text": "World"}
  ]
}
```

Oversized batches are rejected (`BATCH_TOO_LARGE`).

## Status, history, scheduled

```bash
GET  /api/v1/sms/status/{message_id}   # delivery status of one message
GET  /api/v1/sms/history?limit=20      # your message history
GET  /api/v1/sms/scheduled             # scheduled (not yet sent) messages
```

Statuses: `pending`, `queued`, `sent`, `delivered`, `failed`, `expired`,
`rejected`. Provider delivery receipts move a message to its terminal
status automatically.
