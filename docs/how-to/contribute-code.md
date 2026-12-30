# How to add code: a service walkthrough

A task-oriented guide for the most common contribution — a new domain
capability. Vocabulary comes from [CONTEXT.md](../../CONTEXT.md) (`Client`,
`Route`, `Charge`, `Message`…); check [docs/adr/](../adr/) before proposing
something a decision already settled.

## Layout conventions

Every domain service follows the same DDD slice:

```text
cmd/services/<name>-service/     main.go — wiring, config, gRPC server
internal/services/<name>/
  domain/                        entities, value objects, errors
  application/                   use cases (services), ports (interfaces)
  infrastructure/
    repository/                  storage adapters
    grpc/                        gRPC server adapters
api/proto/<name>/*.proto         the contract (generated Go stubs committed)
```

The gateway that exposes the capability to humans/clients calls the service
over gRPC via `*_SERVICE_ADDR` env wiring (see the portal-gateway env in
`deployments/docker-compose.yml`).

## Adding a new domain service

1. **Model the domain first.** Name the concepts after the glossary; if a
   term doesn't exist, add it to `CONTEXT.md` in the same PR.
2. **Write the proto** under `api/proto/<name>/` and generate stubs with the
   pinned toolchain: `bash scripts/proto-regen.sh <name>` (containerized,
   versions pinned in `deployments/docker/proto-gen.Dockerfile`).
3. **Implement domain → application → infrastructure**, keeping ports in
   the application layer so tests can replace storage (see `Charger` in
   billing as the reference for a typed-outcome port).
4. **Wire `cmd/services/<name>-service/main.go`** following any existing
   service: config defaults in `internal/config/config.go`, graceful
   shutdown, `/health` + `/metrics` on the HTTP port.
5. **Compose**: copy a service block in `deployments/docker-compose.yml`
   (build args `SERVICE_NAME`/`SERVICE_PATH`, healthcheck, `depends_on` for
   postgres/kafka), add the gRPC+metrics ports, and wire the address env
   into the gateway that calls it.
6. **Tests**: unit tests in the package, integration tests in
   `test/integration/` if storage needs proving, functional tests in
   `test/functional/` for the HTTP surface.
7. **Migrations**: add `migrations/000146_*.up.sql` + `.down.sql`. Rule
   learned the hard way (see ADR notes in the migration headers): fresh
   databases must apply every migration linearly — guard anything that
   depends on optional components (the Directus pattern in `000007`).

## Changing an existing pipeline stage

The pipeline is one binary, four stages (`cmd/pipeline-worker --stage=`):
router → sender → status → persist, connected via Kafka topics. Stage code
lives in `internal/pipeline/<stage>/stage.go`. Message statuses must go
through the Message Status vocabulary module (`internal/status` — a
vocabulary guard runs in CI, `scripts/check-message-status.sh`).

## Charging money

Any new flow that bills a Client goes through the **Charger** port (billing
application layer) — never write balances directly. It is idempotent on the
commit guard and returns typed outcomes (`Committed`, `AlreadyCommitted`,
`Rejected`, `Transient`).

## Regenerating proto or docs

```bash
bash scripts/proto-regen.sh          # pinned container, all targets
make gen-proto-docs                  # needs protoc-gen-doc on the host
```

## Before you open the PR

Run `make test`, the tier that matches your change, and frontend checks if
you touched the portal — the list is in
[CONTRIBUTING.md](../../CONTRIBUTING.md).
