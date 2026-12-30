# How to customize for your deployment

You run msgswitch as your own hub. This guide covers the three most common
fork-level customizations — providers, routing, pricing — at the
configuration level first (no code), then the code seams if you need more.

## Connect a provider (upstream SMSC)

1. Admin console → **Providers** (or `POST /admin/v1/providers`): name,
   host, port, `system_id`/`password`, bind type, throughput.
2. Set `active` only when the endpoint is actually reachable — the sender
   stage binds synchronously to every active provider at startup and waits
   through connection timeouts otherwise.
3. To test without a real SMSC, create a provider with
   `system_type = "SIMULATOR"`: it is answered by the built-in stub
   (configurable delays/failure rates via the `stub_provider_config` table,
   admin-editable), and delivery receipts come back automatically. The demo
   stack runs exactly this provider.

## Change routing

Routing precedence is a settled decision (ADR-0002): the **Client's own
routes** first, then its reseller's shared route sets, then the platform
default — first match wins, higher `priority` wins ties.

- Per-client rules: admin console → routes (or `client_routes` with
  `owner_type`), matched by operator/country/traffic type/sender
  category/regex with schedules.
- The legacy prefix-pattern generation (`routes` table) is frozen — it
  receives no new features; use managed routes.
- Operator resolution happens by number prefix against `operator_prefixes`
  → the **legacy** operator ids. When you add a country/operator, add both
  the mcc/mnc directory row and its prefixes.

## Change pricing

Two layers coexist:

- **Price Rules** (unified model, `price_rules`): owned by platform /
  reseller / sub-account; resolve the client's Price by country, operator,
  sender category, traffic type, date.
- **Tariff plans** (legacy tarification family): still gate the pipeline —
  a message is rejected by tarification if the resolved operator has no
  active tariff plan/period/tier. New designs should target Price Rules;
  keep a minimal tariff set so the pipeline approves traffic (the demo
  fixtures show a working minimum).

Charging itself goes through the idempotent **Charger** port — a fork that
needs custom billing logic should extend/replace that port (billing
application layer), not poke balances from flow code.

## Beyond configuration — code seams

- **New provider transport** (e.g. an HTTP SMSC API): implement the sender
  side behind the provider factory in `internal/smsc/` (`SIMULATOR`
  system_type shows the seam: the factory returns a stub sender instead of
  an SMPP one).
- **New channel** (viber/whatsapp/hlr…): the Channel axis is orthogonal to
  routes; cascade delivery (`internal/services/cascade`) orchestrates
  multi-channel strategies.
- **White-labeling the portal**: strings live in
  `portal-frontend/src/i18n/{ru,en}.json` (keep both locales in sync) and
  the public pages under `portal-frontend/src/pages/public/`.

Terms like *Provider*, *Route*, *Price*, *Charge* above are glossary terms —
keeping them consistent makes your fork diffable against upstream.
