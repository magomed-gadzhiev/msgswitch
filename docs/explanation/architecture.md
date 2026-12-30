# Architecture: how msgswitch works

An explanation-oriented overview: what the moving parts are, how a message
flows, and where the seams are. Vocabulary follows the domain glossary in
[CONTEXT.md](../../CONTEXT.md); decisions are recorded in
[docs/adr/](../adr/).

## The big picture

```mermaid
flowchart LR
    subgraph Clients
        SMPP[SMPP sessions]
        HTTP[HTTP /api/v1]
    end

    subgraph Ingress
        SG[smpp-gateway]
        CG[client-gateway x2]
        HA[HAProxy]
    end

    subgraph Pipeline[Kafka pipeline — one binary, four stages]
        R[router] --> S[sender] --> ST[status] --> P[persist]
    end

    subgraph Domain[Domain services - gRPC]
        AUTH[auth] --- MSG[messaging]
        ROUT[routing] --- PROV[provider]
        TAR[tarification] --- BILL[billing]
        CAMP[campaign] --- CONT[contact]
        TPL[template] --- WH[webhook]
        AN[analytics] --- AUD[audit]
        CAS[cascade] --- NA[network-analytics]
    end

    PG[(PostgreSQL)] --- PB[PgBouncer]
    RD[(Redis)]
    K[(Kafka)]
    PGN[portal-gateway] --- FE[portal-frontend React]

    SMPP --> SG --> K
    HTTP --> HA --> CG --> K
    CG --> AUTH & MSG & ROUT & AN & BILL
    K --> R
    R & S & ST & P --- PB --- PG
    PGN --> AUTH & MSG & ROUT & PROV & TAR & BILL & CAMP & CONT & TPL & WH & AN & AUD & CAS
    FE --> PGN
```

## The message lifecycle

A **Message** is one logical send request (the client's business unit,
tracked by its **External ID**). It is split into **Segments** — the unit of
transport counting and billing.

1. **Ingress.** A client submits via SMPP (system_id/password) or HTTP
   (`X-API-Key`). The gateway authenticates against the auth service,
   validates the request, and publishes the message to Kafka (`sms.outgoing`).
   Charging happens here through the **Charger** port — an idempotent
   deduction of Price × segments from the client's **Account**.
2. **Router stage.** Resolves the destination **Operator** by number prefix,
   applies the client's **Routing Mode** (legacy / new / hybrid) and picks a
   Route → Provider: the client's own routes first, then its reseller's
   shared route sets, then the platform default. First match wins
   (Routing Resolution, ADR-0002).
3. **Sender stage.** Submits to the provider over SMPP (or the built-in
   stub when the provider's `system_type` is `SIMULATOR`), stores the
   Provider Message ID, and marks the message `sent`. Tarification approves
   or rejects the message against the operator's tariff plan.
4. **Status + persist stages.** Delivery Receipts from the provider flow
   back through Kafka; the status stage maps them onto the Message Status
   vocabulary (`pending → queued → sent → delivered | failed | expired |
   rejected`; `unknown` is never stored), persist writes the rows. Client
   **Webhooks** fire on terminal statuses.

## Gates and services

| Gate | Port | Purpose |
|---|---|---|
| client-gateway (×2) | 8080 | `/api/v1` — client send/status API |
| admin-gateway (×2) | 8081 | `/admin/v1` — staff console API |
| portal-gateway | 8082 | `/portal/v1` — portal SPA backend |
| portal-frontend | 8083 | React SPA (nginx) |
| smpp-gateway | 2775 | SMPP sessions for clients |

HAProxy fronts the duplicated gateways. Behind them, ~15 domain services
(auth, messaging, routing, provider, client, analytics, billing, webhook,
template, contact, campaign, tarification, cascade, audit,
network-analytics) each own their tables and speak gRPC; the pipeline stages
reach PostgreSQL through PgBouncer (transaction pooling).

## The demo kit

A fresh install has schema and services but no providers, routes, tariffs or
users — by design (production bootstrap is explicit: migrations + your own
admin). The demo stack (`make demo-up`) loads fixtures that add exactly the
missing kit: a SIMULATOR provider with a stub config, a platform catch-all
route, RU operator prefixes and tariffs, three demo logins, and 75k messages
of history with a converged billing ledger. See
[ADR-0003](../adr/0003-demo-is-a-separate-disposable-project.md) for why the
demo is a separate Compose project.

## Where to dig deeper

- `internal/pipeline/*/stage.go` — the four pipeline stages.
- `internal/router/` — prefix resolution and routing engines.
- `internal/services/billing/` — the Charger port and Charge idempotency.
- `api/openapi/openapi.yaml` — the client API surface.
- `deployments/docker-compose.yml` — every service, port and healthcheck.
