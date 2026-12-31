# How to connect an HTTP SMS provider (generic HTTP transport)

Many SMS aggregators expose plain HTTP APIs that differ only in
authentication style, request shape, response parsing, and delivery-receipt
(DLR) mapping. For those you do not need to write a Provider Module:
`transport = 'http'` (ADR-0005, decision D3) turns the whole integration
into a declarative config in the `providers.config` JSONB column
(migration `000147`). The implementation lives in
`internal/module/httptransport` and implements the provider SPI
(`pkg/module/provider`).

This guide shows the config vocabulary, then two worked, first-party
examples: **Twilio** and **SMSC.ru**. (Vonage and SMS.ru are the same
recipe — a follow-up ticket covers them.)

## Create the provider row

The legacy SMPP columns are NOT NULL in the DDL, so an HTTP provider is
created with placeholder values for them (they are unused by the http
transport):

```sql
INSERT INTO providers (name, transport, config,
                       host, port, system_id, password, bind_type)
VALUES ('twilio-main', 'http', '<config JSON below>',
        'unused', 443, 'unused', 'unused', 'transceiver');
```

Or through the admin API, setting `transport: "http"` and `config`.

## Config vocabulary

| Field | Meaning |
|---|---|
| `base_url` | Provider API origin, `https://…` |
| `vars` | Named constants usable in `{{…}}` substitutions (e.g. `account_sid`). Shadowing a built-in variable is a config error. |
| `auth` | Outgoing request auth: `basic` (`username`/`password`), `bearer` (`token`), `header` (`name`/`value`), `query` (`name`/`value` — secret in the URL query). Values may contain `{{…}}` substitutions. |
| `submit.method` | HTTP method, default `POST` |
| `submit.path` | Request path template, e.g. `/2010-04-01/Accounts/{{account_sid}}/Messages.json` |
| `submit.content_type` | `application/x-www-form-urlencoded` (default) or `application/json` |
| `submit.params` | Request body: form fields or JSON object; values support `{{…}}` |
| `submit.query` | Extra query parameters; values support `{{…}}` |
| `submit.timeout_ms` | Per-submit timeout, default 10000 |
| `response.message_id` | Dotted path to the provider message id in the JSON response: `sid`, `data.message_id`, `items.0.id`. Required. |
| `error.message` | Dotted path to the error text in non-2xx responses (fallback: raw body) |
| `dlr.auth` | **Required** secret for the incoming DLR webhook (see below). Without it every webhook request is rejected — fail closed. |
| `dlr.message_id_field` | Payload field carrying the provider message id (`MessageSid` for Twilio, `id` for SMSC.ru) |
| `dlr.status_field` | Payload field carrying the status (`MessageStatus` / `status`) |
| `dlr.status_map` | Provider status → internal DLR stat. The internal vocabulary is `DELIVRD` (delivered), `UNDELIV`/`REJECTD` (failed), `EXPIRED`. A status outside the map is delivered as-is and safely ignored downstream — the Message stays `sent`. |

Substitutions available everywhere in templates:
`{{phone}}`, `{{text}}`, `{{sender}}`, `{{message_id}}`, `{{client_id}}`,
`{{provider_id}}` plus your `vars`. An unknown placeholder is a hard error —
a config typo never silently sends an empty field to the provider.

Network failures (DNS/TCP/timeout) surface as *provider unavailable*;
an HTTP 4xx/5xx is an ordinary submit error. Both are transient and
retried through `sms.failed`, the first is additionally counted in the
`provider_unreachable` metric.

## DLR webhook

The sender-stage pipeline-worker serves
`POST /webhooks/dlr/http/{provider_id}` on its metrics port (no extra
server). The `{provider_id}` path segment selects the provider — the
webhook secret and status mapping come from that row's `providers.config`.
Auth is mandatory: `bearer` (`Authorization: Bearer …`), `header`
(any shared-secret header) or `query` (a constant query/form parameter —
useful when the provider echoes URL parameters back, as Twilio and
SMSC.ru do). Comparison is constant-time; unknown provider → 404, wrong
secret → 401, provider without `dlr.auth` → 503.

Point the provider's callback URL at
`https://<hub-host>:<metrics-port>/webhooks/dlr/http/<provider_id>?secret=<shared secret>`
— the `?secret=…` lands in the query string, and providers that forward
URL parameters in the POST body (SMSC.ru does) also work with `query`
auth.

## First-party example: Twilio

Verified against the Twilio Messages resource:
[api.twilio.com/docs/messaging/api/message-resource](https://www.twilio.com/docs/messaging/api/message-resource).
Send is `POST https://api.twilio.com/2010-04-01/Accounts/{AccountSid}/Messages.json`
with HTTP Basic auth where the **username is the Account SID** and the
password is the Auth Token; body params `To`, `From`, `Body` (+ optional
`StatusCallback`); the JSON response carries `sid`; lifecycle statuses are
`queued → sent → delivered | failed | undelivered`. Status callbacks arrive
as form-encoded POSTs with `MessageSid` and `MessageStatus`
([webhook request](https://www.twilio.com/docs/messaging/guides/webhook-request));
query-string parameters of the callback URL are preserved in the request,
which is how the shared secret travels.

```json
{
  "base_url": "https://api.twilio.com",
  "vars": { "account_sid": "ACxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx" },
  "auth": {
    "type": "basic",
    "username": "{{account_sid}}",
    "password": "<your Auth Token>"
  },
  "submit": {
    "path": "/2010-04-01/Accounts/{{account_sid}}/Messages.json",
    "content_type": "application/x-www-form-urlencoded",
    "params": {
      "To": "{{phone}}",
      "From": "{{sender}}",
      "Body": "{{text}}",
      "StatusCallback": "https://hub.example.com:9102/webhooks/dlr/http/{{provider_id}}?secret=<webhook secret>"
    }
  },
  "response": { "message_id": "sid" },
  "error": { "message": "message" },
  "dlr": {
    "auth": { "type": "query", "name": "secret", "value": "<webhook secret>" },
    "message_id_field": "MessageSid",
    "status_field": "MessageStatus",
    "status_map": {
      "delivered": "DELIVRD",
      "failed": "UNDELIV",
      "undelivered": "UNDELIV"
    }
  }
}
```

`queued`/`sent`/`accepted` are deliberately left out of the map: the
Message is already in `sent`, and a non-terminal receipt must not change
it. `canceled` → `REJECTD` is a reasonable addition if you use Twilio
cancellation.

## First-party example: SMSC.ru

Verified against the SMSC.ru HTTP API
([smsc.ru/api/http](https://smsc.ru/api/http/)). The REST send is
`POST https://smsc.ru/rest/send/` with a JSON body — `login` +
`psw` (or `apikey`), `phone`, `mes`, `sender`; the response is
`{"id": <number>, "cnt": <n>}` and errors are
`{"error": "…", "error_code": N}`. Delivery statuses are numeric codes
(status callback or `rest/history`): `-1` waiting, `0` passed to
operator, `1` delivered, `3` expired, `20` cannot deliver, `22` invalid
number, `23` forbidden, `24` insufficient funds, `25` unreachable
number. The status callback (configured in the SMSC.ru dashboard as the
"обработчик статусов") is a form-encoded POST carrying `id`, `phone`,
`status`, `err`, … and **re-sends the parameters of the handler URL after
`?` in the POST body** — that is exactly our `query` auth.

```json
{
  "base_url": "https://smsc.ru",
  "submit": {
    "path": "/rest/send/",
    "content_type": "application/json",
    "params": {
      "login": "<your login>",
      "psw": "<your password or API key>",
      "phone": "{{phone}}",
      "mes": "{{text}}",
      "sender": "{{sender}}"
    }
  },
  "response": { "message_id": "id" },
  "error": { "message": "error" },
  "dlr": {
    "auth": { "type": "query", "name": "secret", "value": "<webhook secret>" },
    "message_id_field": "id",
    "status_field": "status",
    "status_map": {
      "1": "DELIVRD",
      "3": "EXPIRED",
      "20": "UNDELIV",
      "22": "UNDELIV",
      "23": "REJECTD",
      "24": "UNDELIV",
      "25": "UNDELIV"
    }
  }
}
```

Set the dashboard handler URL to
`https://hub.example.com:9102/webhooks/dlr/http/<provider_id>?secret=<webhook secret>`.
Intermediate codes (`-1`, `0`) are left unmapped on purpose — same rule as
for Twilio.

## Security notes

- Provider credentials and webhook secrets live in `providers.config`
  JSONB in plaintext. Secrets-at-rest encryption is separate work and must
  not regress (ADR-0005, Consequences). Rotate any credential that was ever
  committed to git — the migration `000076` lesson is why this repo ships
  **no seed migrations with third-party credentials**.
- The webhook rejects everything that is not an authenticated POST for a
  known provider: without `dlr.auth` configured the endpoint answers 503 to
  all requests (fail closed), so nobody can mark messages delivered.

## Beyond the vocabulary

If an aggregator needs something the config cannot express (signatures,
batch endpoints, polling), that is the boundary where it becomes a coded
Provider Module: implement `provider.Transport` in an
`internal/module/...` package and register it in `cmd/pipeline-worker`.
See `docs/how-to/customize.md` for the module seams.
