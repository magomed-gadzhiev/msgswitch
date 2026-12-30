# msgswitch

[![Release](https://img.shields.io/github/v/release/magomed-gadzhiev/msgswitch)](https://github.com/magomed-gadzhiev/msgswitch/releases)
[![CI](https://github.com/magomed-gadzhiev/msgswitch/actions/workflows/ci.yml/badge.svg)](https://github.com/magomed-gadzhiev/msgswitch/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

Open-source SMS/messaging platform — a message switch. It receives messages
from customers over SMPP and HTTP, routes them to upstream providers, bills
per segment, and reports delivery back.

- **Ingress**: SMPP gateway for client sessions; HTTP and gRPC gateways.
- **Routing**: operator-prefix resolution, managed routes, per-client routes,
  reseller route sets, platform fallback.
- **Billing**: per-segment charging with idempotent Charge semantics, balance
  and transaction ledger, price rules, reseller pricing tiers.
- **Delivery**: pipeline (router → sender → status → persist) over Kafka, DLR
  receipts, delivery receipts mapped back to client webhooks.
- **Portal**: React SPA for clients, resellers and platform staff — campaigns,
  contacts, sender names, analytics, admin console.
- **Ops**: Docker Compose manifests, Prometheus/Grafana/Loki stack behind a
  profile, healthchecks everywhere.

| Portal — command center | Portal — messages |
| --- | --- |
| ![Command center](docs/assets/screenshots/command-center.png) | ![Messages](docs/assets/screenshots/messages.png) |

## Quickstart: a working stack in one command

Requirements: Docker with the Compose plugin (≥ 2.24) and ~8 GB of free RAM.
The first start builds the images from source (10–30 minutes); later starts
are fast. Tagged releases also publish prebuilt images to
`ghcr.io/magomed-gadzhiev/msgswitch`.

```bash
git clone https://github.com/magomed-gadzhiev/msgswitch.git
cd msgswitch
make demo-up
```

`make demo-up` runs a **disposable demo stack** as a separate Compose project
(`sms-demo`) with its own volumes and ports — your existing containers and
data are never touched. When it finishes, open:

- **Portal UI**: <http://localhost:28083> — log in as `client@demo.local`,
  password `Admin123!` (also `admin@demo.local` for the platform admin and
  `reseller@demo.local` for the reseller console).
- The database ships with 75 000 demo messages, campaigns, contacts, tariffs
  and a converged billing ledger.

Send a real message through the built-in simulator provider and watch it
reach `delivered`:

```bash
curl -s -X POST http://localhost:28080/api/v1/sms/send \
  -H "X-API-Key: demo-main-key-001" -H "Content-Type: application/json" \
  -d '{"source":"Demo","destination":"79851234567","text":"Hello from the demo!"}'
```

The response returns the `message_id`; refresh the portal's «Сообщения» page
or poll the status endpoint — the charge appears in the billing ledger too.
Everything is scoped to the demo project; `make demo-down` removes all
containers, volumes and data.

The full tour with what to look at: [docs/getting-started/demo.md](docs/getting-started/demo.md).

## Running the core stack (not the demo)

```bash
cp deployments/.env.example deployments/.env   # set strong passwords
docker compose --env-file deployments/.env -f deployments/docker-compose.yml up -d
make migrate                                    # apply schema migrations
```

Optional services live behind Compose profiles: `--profile monitoring`
(Prometheus/Grafana/Loki), `--profile ha` (second gateway replicas),
`--profile cms` (Directus). See [docs/reference/ports.md](docs/reference/ports.md)
for the port map and [docs/reference/env-vars.md](docs/reference/env-vars.md)
for configuration.

## Repository layout

```text
api/              API definitions: OpenAPI, protobuf, generated Go stubs
cmd/              service entry points (gateways, pipeline, domain services)
configs/          example application configuration
deployments/      Dockerfiles, Compose files, monitoring configs
docs/             documentation (getting-started, reference, explanation, how-to)
internal/         Go application and domain packages
migrations/       PostgreSQL migrations (apply linearly on a fresh database)
portal-frontend/  React/Vite portal
scripts/          migrate, demo-up/down, prod deploy/rollback helpers
test/             functional, integration and load test assets
```

## Documentation

| Path | What it is |
|---|---|
| [docs/getting-started/demo.md](docs/getting-started/demo.md) | The 10-minute demo tour |
| [docs/explanation/architecture.md](docs/explanation/architecture.md) | How the platform works |
| [docs/reference/ports.md](docs/reference/ports.md) · [env-vars.md](docs/reference/env-vars.md) | Ports and configuration reference |
| [CONTEXT.md](CONTEXT.md) | Domain glossary (ubiquitous language) |
| [docs/adr/](docs/adr/) | Architecture decision records |
| [docs/legacy/ru/](docs/legacy/ru/README.md) | Legacy Russian documentation (unmaintained) |

## Contributing

See [CONTRIBUTING.md](CONTRIBUTING.md). Questions and ideas go to
[Discussions](https://github.com/magomed-gadzhiev/msgswitch/discussions);
security issues are reported privately per [SECURITY.md](SECURITY.md).

## License

MIT. See [LICENSE](LICENSE).
