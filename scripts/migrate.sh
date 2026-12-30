#!/usr/bin/env bash
# Apply database migrations with the pinned golang-migrate image.
#
# The single migration runner for every environment: local stand, demo
# stack, and production (deploy-prod.sh calls it). Finds the compose
# project's postgres container, joins its network, and runs `migrate`.
#
# Usage:
#   scripts/migrate.sh                # apply all pending (up)
#   scripts/migrate.sh up
#   scripts/migrate.sh down [N|-all]  # roll back N migrations
#   scripts/migrate.sh force V        # repair a dirty database (rare!)
#
# Env overrides:
#   COMPOSE_PROJECT  compose project owning the postgres service (default: deployments)
#   ENV_FILE         env file to read POSTGRES_PASSWORD from
#                    (default: deployments/.env, falling back to deployments/.env.prod)
#   DATABASE_URL     full DSN — skips env file lookup entirely
#   MIGRATE_IMAGE    image tag (default: migrate/migrate:v4.17.1)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
MIGRATE_IMAGE="${MIGRATE_IMAGE:-migrate/migrate:v4.17.1}"
COMPOSE_PROJECT="${COMPOSE_PROJECT:-deployments}"

CMD="${1:-up}"
[ $# -gt 0 ] && shift

if [ -n "${DATABASE_URL:-}" ]; then
  DSN="$DATABASE_URL"
else
  ENV_FILE="${ENV_FILE:-$REPO_ROOT/deployments/.env}"
  [ -f "$ENV_FILE" ] || ENV_FILE="$REPO_ROOT/deployments/.env.prod"
  [ -f "$ENV_FILE" ] || { echo "ERROR: no env file (deployments/.env or .env.prod) and DATABASE_URL is unset" >&2; exit 1; }
  POSTGRES_PASSWORD="$(grep -E '^POSTGRES_PASSWORD=' "$ENV_FILE" | head -1 | cut -d= -f2-)"
  [ -n "$POSTGRES_PASSWORD" ] || { echo "ERROR: POSTGRES_PASSWORD not found in $ENV_FILE" >&2; exit 1; }
  DSN="postgres://smpp:${POSTGRES_PASSWORD}@postgres:5432/smpp_db?sslmode=disable"
fi

# Locate the postgres container of the target compose project and join
# its network, so this works for the base stack and the sms-demo project.
PG_CID="$(docker ps -q \
  --filter "label=com.docker.compose.project=$COMPOSE_PROJECT" \
  --filter "label=com.docker.compose.service=postgres" | head -1)"
if [ -z "$PG_CID" ]; then
  echo "ERROR: no running postgres service in compose project '$COMPOSE_PROJECT'." >&2
  echo "Start it first: docker compose -p $COMPOSE_PROJECT ... up -d postgres" >&2
  exit 1
fi
NET="$(docker inspect "$PG_CID" --format '{{range $k, $_ := .NetworkSettings.Networks}}{{$k}}{{end}}')"

echo "==> migrate $CMD (project=$COMPOSE_PROJECT network=$NET image=$MIGRATE_IMAGE)"
exec docker run --rm \
  -v "$REPO_ROOT/migrations:/migrations:ro" \
  --network "$NET" \
  "$MIGRATE_IMAGE" \
  -path=/migrations \
  -database="$DSN" \
  "$CMD" "$@"
