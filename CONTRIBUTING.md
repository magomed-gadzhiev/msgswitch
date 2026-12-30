# Contributing

Thanks for improving msgswitch. This file is the entry point; the detailed
how-tos live in `docs/`.

## Development environment

Everything runs through Docker Compose — you do not need a local Go or Node
toolchain (the `dev` Compose service carries the Go toolchain, and the
devcontainer setup gives you both toolchains for free).

```bash
cp deployments/.env.example deployments/.env          # set local passwords
docker compose --env-file deployments/.env -f deployments/docker-compose.yml up -d
```

The fastest loop for code changes: the demo stack (`make demo-up`) is a
full working platform on ports 28080–28083 in its own project — it never
interferes with your test databases.

`golang`, `golangci-lint`, and the frontend toolchain (`npm`) run inside
containers in CI; locally you can use the `dev` service or a devcontainer
(`.devcontainer/`).

## Branch → test → pull request

1. Branch from `main`.
2. Keep changes focused; include tests for behavior changes.
3. Run the relevant checks (below) before opening the PR.
4. Describe the change, motivation, and verification in the PR; the PR
   template mirrors this list.

Commit messages follow
[Conventional Commits](https://www.conventionalcommits.org/en/v1.0.0/):
`feat:`, `fix:`, `docs:`, `test:`, `refactor:`, `chore:` — `feat` and `fix`
drive release notes and version bumps.

## Checks

| Make target | What it runs | Needs |
|---|---|---|
| `make test` | `go test ./...` (short) | nothing |
| `make test-integration` | storage/kafka/auth integration tier | running postgres |
| `make test-functional` | HTTP/gRPC functional tier | running postgres + redis + kafka |
| `make test-e2e` | Playwright portal suite | full stack + `e2e/.env.e2e` (see [docs/development/testing.md](docs/development/testing.md)) |
| `make migrate` | applies pending migrations | running postgres |

Frontend (in `portal-frontend/`): `npm ci`, `npm run typecheck`,
`npm run lint`, `npm test`.

CI (`.github/workflows/ci.yml`) runs vet/build/short tests, the frontend
checks, and the integration + functional tiers with real postgres/kafka —
matching the Make targets.

## Where things live

- [docs/explanation/architecture.md](docs/explanation/architecture.md) —
  the map: pipeline stages, domain services, gateways.
- [docs/how-to/contribute-code.md](docs/how-to/contribute-code.md) —
  "add a service" end-to-end walkthrough.
- [CONTEXT.md](CONTEXT.md) — the domain glossary. Use these terms in code,
  tests and PR descriptions (`Client`, `Route`, `Charge`, `Segment`…);
  don't drift to the words the glossary marks as avoided.
- [docs/adr/](docs/adr/) — decisions already made; check before proposing
  the opposite.

> The Go module path (`github.com/smpp-server/smpp-server`) is historical
> — the repository is `magomed-gadzhiev/msgswitch`. Keep import paths as
> they are; a coordinated rename is tracked as future work.

## Pre-commit hooks

Optional but recommended: `git config core.hooksPath .githooks` enables the
fast vet/build gate from `scripts/check.sh`.

## Security

Never commit secrets, real provider credentials, or private infrastructure
details. Vulnerabilities go through
[SECURITY.md](SECURITY.md) (private reporting), not public issues.

## Questions

[Discussions](https://github.com/magomed-gadzhiev/msgswitch/discussions) is
the right place for "how do I…" before it becomes an issue.
