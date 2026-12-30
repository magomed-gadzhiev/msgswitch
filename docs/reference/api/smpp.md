# SMPP client onboarding

Clients can submit over SMPP instead of HTTP. The SMPP gateway listens on
port 2775 (see [../ports.md](../ports.md)).

## Bind credentials

A bind authenticates the `system_id` **as an API key** through the same
auth path as HTTP `X-API-Key` (`internal/gateway/smpp/server/auth_adapter.go`
→ auth service). So:

1. the client creates an API key in the portal (**Интеграции → API-ключи**);
2. that key string is used as the SMPP `system_id`;
3. the `password` field is accepted by the protocol but is not the primary
   credential — keep it set to a non-empty value of the client's choice.

All bind types are supported (`bind_transmitter`, `bind_receiver`,
`bind_transceiver`). Sessions are tracked in Redis; enquire-link keeps them
alive.

## Submitting messages

`submit_sm` follows the same domain rules as the HTTP API: the source
address should be a registered **Sender Name**, the destination is an
international-format MSISDN, and messages are split into **Segments**
(billing per segment, idempotent Charge at submission).

## Delivery receipts

Provider DLRs are matched back to the original message by **Provider
Message ID** and mapped onto the Message Status vocabulary. Client-facing
delivery callbacks go through **Webhooks** (portal-configured) rather than
SMPP deliver_sm — an SMPP session is an ingress, not a DLR egress.

## Operations notes

- Rate limiting is per session (default 100 msg/s; configurable per client).
- The gateway publishes `/health` and `/metrics` on its service ports.
- The demo stack publishes SMPP internally only; the quickstart flow uses
  the HTTP API.
