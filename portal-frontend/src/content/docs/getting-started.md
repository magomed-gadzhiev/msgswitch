---
title: "Getting Started"
order: 1
---

# Getting Started

This portal talks to **your own deployment** of msgswitch, an open-source
SMS/messaging platform. This guide sends your first message in minutes.

## Prerequisites

- An account on this portal (self-register from the login page, or ask the
  platform administrator).
- An API key (create one under **Интеграции → API-ключи**).

## Quick Start

### 1. Get your API key

Open **Интеграции → API-ключи** and create a key with the
`messages:send` scope. The key is shown once — store it safely.

### 2. Point at your gateway

The client HTTP API is served by the client gateway. On a default stack it
is `http://localhost:8080`; in the demo stack it is
`http://localhost:28080`. All examples below use `$BASE` for that URL.

### 3. Send your first message

```bash
curl -X POST $BASE/api/v1/sms/send \
  -H "X-API-Key: YOUR_API_KEY" \
  -H "Content-Type: application/json" \
  -d '{"source": "MyCompany", "destination": "79001234567", "text": "Your verification code: 1234"}'
```

The response carries the message id and status:

```json
{"message_id": "…", "status": "queued", "segment_count": 1, "created_at": "…"}
```

### 4. Track delivery

```bash
curl -H "X-API-Key: YOUR_API_KEY" $BASE/api/v1/sms/status/{message_id}
```

Statuses follow the message lifecycle: `pending → queued → sent →
delivered | failed | expired | rejected`. Delivery receipts from the
provider update the status automatically; the portal's «Сообщения» page
shows the same history.

> On the demo stack every message goes through the built-in simulator
> provider and reaches `delivered` within seconds.
