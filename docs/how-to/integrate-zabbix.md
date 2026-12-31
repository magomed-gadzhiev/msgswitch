# How to send alerts from Zabbix as SMS

[Zabbix](https://www.zabbix.com/) monitors your infrastructure; this guide
wires its notifications to the msgswitch **Client API** so trigger problems
arrive as SMS. The integration is a standard Zabbix **webhook media type** —
no hub-side code and no extension of the platform: integrations consume the
public API, they are not modules (ADR-0005, decision 5). See
[customize.md](customize.md) for where integrations sit among the extension
options.

What you need:

- the Client API base URL of your hub (`https://…`, port 8080; the demo
  stack serves it on `http://localhost:28080`),
- an API key issued to your client account in the portal
  («Интеграции → API-ключи»).

The API surface used here is documented in
[client-api.md](../reference/api/client-api.md): one endpoint,
`POST /api/v1/sms/send` with `{"source", "destination", "text"}`.

## Create the media type

Alerts → **Media types** → *Create media type*, then:

1. **Type**: `Webhook`.
2. **Parameters**:

   | Parameter | Value | Notes |
   |---|---|---|
   | `URL` | `https://sms.example.com` | Client API base URL. Demo stand: `http://localhost:28080`. |
   | `APIKey` | `<your API key>` | Sent as the `X-API-Key` header. |
   | `To` | `{ALERT.SENDTO}` | Recipient phone, taken from the user's media "Send to" field. |
   | `Source` | `Zabbix` | Sender name shown to recipients, ≤ 21 chars per the API contract. |
   | `Message` | `{ALERT.MESSAGE}` | Alert text. |
   | `HTTPProxy` | *(empty)* | Zabbix's default parameter — keep it; the script passes it to `setProxy`. |

3. **Script** (Zabbix 5.4+; the engine is Duktape, so stay with ES5 —
   `var`, no arrow functions):

   ```javascript
   var params = JSON.parse(value),
       req = new HttpRequest(),
       resp,
       result;

   req.addHeader('Content-Type: application/json');
   req.addHeader('X-API-Key: ' + params.APIKey);
   req.setProxy(params.HTTPProxy);

   resp = req.post(params.URL + '/api/v1/sms/send', JSON.stringify({
       source: params.Source,
       destination: params.To,
       text: params.Message
   }));

   Zabbix.log(4, '[ msgswitch webhook ] HTTP ' + req.getStatus() + ': ' + resp);

   // The platform answers 200 on acceptance (the OpenAPI file also mentions
   // 202 — accept both).
   if (req.getStatus() != 200 && req.getStatus() != 202) {
       throw 'msgswitch send failed: HTTP ' + req.getStatus() + ' ' + resp;
   }

   result = JSON.parse(resp);

   // With "Process tags" enabled these land on the problem event, so you
   // can correlate an alert with the SMS later.
   return JSON.stringify({
       tags: {
           message_id: result.message_id,
           sms_status: result.status
       }
   });
   ```

4. **Timeout**: 10s is plenty for an inline send.
5. Enable **Process tags** (the script returns `message_id` / `sms_status`
   tags).
6. **Message templates**: add one per operation you will use (e.g.
   *Problem*) — `{ALERT.MESSAGE}` is filled from the media type's own
   template, a sensible default:

   ```
   [Zabbix] {EVENT.NAME} on {HOST.NAME}
   ```

7. Save, then click **Test** on the media type row and fill the parameters
   with real values (see below).

## Attach it to users and actions

1. Users → *(user)* → **Media** → *Add*: media type *msgswitch SMS*,
   **Send to** — the phone number in international format (the API accepts
   up to 21 chars).
2. Alerts → **Actions** → *Trigger actions*: add an operation **Send
   message to users** via the media type. Without an action nothing is sent
   — a media type alone never fires.

## Test the payload

Use the demo stack so the test sends real (simulated) traffic through the
platform. Bring it up with `bash scripts/demo-up.sh` — the demo Client API
listens on `http://localhost:28080` and the quickstart key is
`demo-main-key-001`.

Media type **Test** tab values:

```
URL       = http://localhost:28080
APIKey    = demo-main-key-001
To        = 79851234567
Source    = Zabbix
Message   = [Zabbix] Disk / is almost full on web-01
HTTPProxy = (empty)
```

The equivalent of what the script does, directly with curl — the exact
`POST /api/v1/sms/send` the webhook performs:

```bash
curl -s -X POST http://localhost:28080/api/v1/sms/send \
  -H "X-API-Key: demo-main-key-001" -H "Content-Type: application/json" \
  -d '{"source":"Zabbix","destination":"79851234567","text":"[Zabbix] Disk / is almost full on web-01"}'
```

Response `200`:

```json
{"message_id": "b48f955f-…", "status": "queued", "segment_count": 1, "created_at": "…"}
```

`status` starts at `queued` and reaches `sent` within a second or two.
`delivered` follows within seconds **on a warmed stand** — but the very
first message on a freshly seeded demo stand (75 000 seed messages in the
backlog) can stay at `sent` for good: a late `sent` status event can
overwrite the delivery receipt in the status pipeline, and the
dlr-delivery log shows `failed to process StatusUpdate error="key not
found"` for that message. That is a demo-backlog race, not a contract of
the API — send a second message and it walks to `delivered` in seconds.
On a real hub the same request works against your Client API base URL
with your own key — no demo values in production configs.

Errors are stable JSON codes (`INVALID_TOKEN`, `MISSING_CREDENTIALS`, …)
with 4xx/5xx HTTP codes — the script throws on any of them and Zabbix
marks the notification failed (see the webhook's runtime log for the
`Zabbix.log` line).

## Delivery status: polling, not callbacks

The webhook is fire-and-forget: after the `200` the platform owns the
message. To find out what happened to it, ask the API:

```bash
curl -s http://localhost:28080/api/v1/sms/status/b48f955f-… \
  -H "X-API-Key: demo-main-key-001"
```

```json
{"created_at": "…", "message_id": "b48f955f-…", "sent_at": "…", "smpp_message_id": "stub-…", "status": "delivered", "status_message": "", "submitted_at": "…"}
```

Right after the send the status endpoint may briefly answer
`404 {"error":{"code":"NOT_FOUND", …}}` until the first pipeline stage has
persisted the message — poll again after a second. Statuses are drawn
from the vocabulary `pending → queued → sent → delivered | failed |
expired | rejected`; on a freshly seeded stand a message can stop at
`sent` (the first-message race above), on a warmed stand `delivered`
follows in seconds.
`GET /api/v1/sms/history?limit=20` lists recent messages if you lost the
id. There is **no callback in this direction**: the platform's DLR webhook
(`/webhooks/dlr/http/{provider_id}`) carries *provider* delivery receipts
into the platform and is not exposed to Zabbix. If you want failed-delivery
alerts back in Zabbix, poll
`GET /api/v1/sms/status/{message_id}` from a Zabbix external check or a
scheduled script — the API has no push channel for client delivery states.

## Security notes

- The API key sits in the media type `APIKey` parameter — visible to
  everyone who can edit media types. Issue a dedicated key for Zabbix and
  rotate it if an admin leaves.
- Only Zabbix servers talk to the Client API; put the hub behind TLS and
  restrict access at your edge as usual. Demo values
  (`demo-main-key-001`, `localhost:28080`) never belong in a production
  media type.
