#!/usr/bin/env bash
# Bring up the disposable demo stack as a SEPARATE compose project (sms-demo).
#
# Nothing here touches a real stand: the project has its own volumes,
# network and database; `scripts/demo-down.sh` removes every trace.
# First run: postgres → migrations → demo fixtures → full stack.
# Re-runs are restart-safe (the demo marker short-circuits seeding).
#
# Portal:  http://localhost:28083   admin@demo.local / Admin123!
#          (also demo-client@demo.local, demo-reseller@demo.local)
# API key: demo-main-key-001  (client Demo-Main, port 28080)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$REPO_ROOT/deployments"

PROJECT="sms-demo"
ENV_FILE="$REPO_ROOT/deployments/.env.demo"

if [ ! -f "$ENV_FILE" ]; then
  echo "==> creating $ENV_FILE from .env.demo.example"
  cp "$ENV_FILE.example" "$ENV_FILE"
fi

COMPOSE=(docker compose -p "$PROJECT"
         -f docker-compose.yml -f docker-compose.demo.yml
         --env-file "$ENV_FILE")

DEMO_MSG_COUNT="${DEMO_MSG_COUNT:-$(grep -E '^DEMO_MSG_COUNT=' "$ENV_FILE" | cut -d= -f2- | tail -n 1)}"
DEMO_MSG_COUNT="${DEMO_MSG_COUNT:-75000}"

echo "==> demo stack: project=$PROJECT"
${COMPOSE[@]} up -d --wait postgres

# Restart-safe bootstrap: two-step marker check (a direct reference to
# demo_meta fails at plan time when the table does not exist yet).
MARKED=f
if [ "$(${COMPOSE[@]} exec -T postgres psql -U smpp -d smpp_db -tAc \
  "SELECT to_regclass('public.demo_meta') IS NOT NULL")" = "t" ]; then
  MARKED=$(${COMPOSE[@]} exec -T postgres psql -U smpp -d smpp_db -tAc \
    "SELECT EXISTS (SELECT 1 FROM demo_meta WHERE key = 'demo')")
fi
if [ "$MARKED" != "t" ]; then
  echo "==> fresh demo database: migrations + fixtures"
  COMPOSE_PROJECT="$PROJECT" ENV_FILE="$ENV_FILE" bash "$REPO_ROOT/scripts/migrate.sh" up
  SMS_DEMO_TARGET=demo DEMO_MSG_COUNT="$DEMO_MSG_COUNT" \
    COMPOSE_PROJECT="$PROJECT" ENV_FILE="$ENV_FILE" \
    bash "$REPO_ROOT/scripts/demo-seed.sh"
else
  echo "==> demo database already seeded — skipping fixtures (restart-safe)"
fi

echo "==> starting the demo stack (this can take a few minutes on first run)"
# По умолчанию — быстрый путь: готовые образы с GHCR. SMS_DEMO_BUILD=1 собирает
# из исходников (CI quickstart): иначе compose при смене схемы в PR тянет старый
# release-образ против новой схемы БД, и стек ломается на смешении версий.
if [ "${SMS_DEMO_BUILD:-0}" = "1" ]; then
  ${COMPOSE[@]} up -d --build --wait --wait-timeout 900
else
  ${COMPOSE[@]} up -d --wait --wait-timeout 900
fi

cat <<'EOF'

==============================================================
  Demo stack is up (compose project: sms-demo)

  Portal UI    http://localhost:28083
  Portal API   http://localhost:28082   (/portal/v1/...)
  Client API   http://localhost:28080   (/api/v1/..., X-API-Key)
  Admin API    http://localhost:28081

  Logins (password for all: Admin123!)
    admin@demo.local          platform administrator
    client@demo.local         client "Demo-Main"
    reseller@demo.local       reseller

  Send a test SMS (goes through the built-in simulator):
    curl -s -X POST http://localhost:28080/api/v1/sms/send \
      -H "X-API-Key: demo-main-key-001" -H "Content-Type: application/json" \
      -d '{"source":"Demo","destination":"79851234567","text":"Hello from the demo!"}'

  Remove everything:  make demo-down
==============================================================
EOF
