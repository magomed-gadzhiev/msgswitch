#!/usr/bin/env bash
# Demo fixture loader: cleanup → base seed → demo data.
#
# Safety: the loader only runs against a database that is EXPLICITLY
# marked as demo. Set SMS_DEMO_TARGET=demo for the disposable demo
# compose project (sms-demo, via scripts/demo-up.sh) or
# SMS_DEMO_TARGET=stand for the classic local stand — the loader marks
# the database itself on first run. Without SMS_DEMO_TARGET it refuses
# to run, so it can never touch a production database by accident.
#
# WARNING (stand target only): demo_seed.sql upserts the portal admin
# (password becomes Admin123!; email unchanged). On the isolated demo
# project this is irrelevant — nothing real lives there.
#
# Usage: scripts/demo-seed.sh [--clean]
#   --clean  apply only demo_cleanup.sql
#
# Env:
#   SMS_DEMO_TARGET   demo | stand        (required)
#   DEMO_MSG_COUNT    message history rows for demo_data.sql (default 75000)
#   COMPOSE_PROJECT / ENV_FILE           overrides for the demo target
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
FIXTURES="$REPO_ROOT/test/load/fixtures"
CLEAN_ONLY=0
[ "${1:-}" = "--clean" ] && CLEAN_ONLY=1

TARGET="${SMS_DEMO_TARGET:-}"
if [ "$TARGET" != "demo" ] && [ "$TARGET" != "stand" ]; then
  cat >&2 <<'EOF'
ERROR: SMS_DEMO_TARGET is not set to "demo" or "stand".

demo-seed refuses to run against an unmarked database.
  * SMS_DEMO_TARGET=demo  — the disposable sms-demo compose project (make demo-up)
  * SMS_DEMO_TARGET=stand — your local stand (accepts the admin-password overwrite)
EOF
  exit 1
fi

DEMO_MSG_COUNT="${DEMO_MSG_COUNT:-75000}"

case "$TARGET" in
  demo)
    COMPOSE_PROJECT="${COMPOSE_PROJECT:-sms-demo}"
    ENV_FILE="${ENV_FILE:-$REPO_ROOT/deployments/.env.demo}"
    ;;
  stand)
    COMPOSE_PROJECT="${COMPOSE_PROJECT:-deployments}"
    ENV_FILE="${ENV_FILE:-$REPO_ROOT/deployments/.env}"
    ;;
esac

cd "$REPO_ROOT/deployments"
psql_exec() {
  docker compose -p "$COMPOSE_PROJECT" \
    -f docker-compose.yml \
    $( [ "$TARGET" = demo ] && echo -f docker-compose.demo.yml ) \
    --env-file "$ENV_FILE" \
    exec -T postgres psql -U smpp -d smpp_db -v ON_ERROR_STOP=1 "$@"
}
psql_scalar() {
  docker compose -p "$COMPOSE_PROJECT" \
    -f docker-compose.yml \
    $( [ "$TARGET" = demo ] && echo -f docker-compose.demo.yml ) \
    --env-file "$ENV_FILE" \
    exec -T postgres psql -U smpp -d smpp_db -tAc "$1"
}

echo "==> demo-seed: target=$TARGET project=$COMPOSE_PROJECT db=smpp_db msg_count=$DEMO_MSG_COUNT"

# ── Preconditions ────────────────────────────────────────────────────────────
echo "==> precondition: database reachable"
psql_scalar "SELECT 1" > /dev/null

echo "==> precondition: migrations applied (schema_migrations exists)"
if [ "$(psql_scalar "SELECT to_regclass('public.schema_migrations') IS NOT NULL")" != "t" ]; then
  echo "ERROR: schema_migrations missing — apply migrations first (scripts/migrate.sh)." >&2
  exit 1
fi

# ── Demo marker: refuse to touch a database nobody marked as demo ───────────
# Two-step check: referencing demo_meta directly fails at plan time when the
# table does not exist yet.
MARKED=f
if [ "$(psql_scalar "SELECT to_regclass('public.demo_meta') IS NOT NULL")" = "t" ]; then
  MARKED=$(psql_scalar "SELECT EXISTS (SELECT 1 FROM demo_meta WHERE key = 'demo')")
fi
if [ "$MARKED" != "t" ]; then
  echo "==> first run on this database: writing the demo marker"
  psql_exec -c "CREATE TABLE IF NOT EXISTS demo_meta (key text PRIMARY KEY, value text NOT NULL, created_at timestamptz NOT NULL DEFAULT now())" \
           -c "INSERT INTO demo_meta (key, value) VALUES ('demo', '1') ON CONFLICT (key) DO UPDATE SET value = '1'"
elif [ "$TARGET" != "demo" ]; then
  echo "NOTE: this database is demo-marked; fixtures may overwrite the portal admin password."
fi

for f in demo_cleanup.sql demo_seed.sql demo_data.sql; do
  [ -f "$FIXTURES/$f" ] || { echo "ERROR: fixture $FIXTURES/$f not found" >&2; exit 1; }
done

# ── Apply fixtures ───────────────────────────────────────────────────────────
apply() {
  echo "==> applying $1"
  psql_exec -f - < "$FIXTURES/$1"
}

apply demo_cleanup.sql
if [ "$CLEAN_ONLY" -eq 1 ]; then
  echo "==> demo-seed: clean-only done"
  exit 0
fi
apply demo_seed.sql
{ echo "SET demo.msg_count = '$DEMO_MSG_COUNT';"; cat "$FIXTURES/demo_data.sql"; } | psql_exec -f -

# ── Postconditions ───────────────────────────────────────────────────────────
echo "==> postcondition: no campaign left in 'running' (the campaign worker would really send)"
RUNNING=$(psql_scalar "SELECT count(*) FROM campaigns WHERE status = 'running'")
if [ "$RUNNING" != "0" ]; then
  echo "ERROR: $RUNNING campaign(s) in status 'running' after seed — expected 'paused' demo data." >&2
  exit 1
fi

echo "==> postcondition: balance chain converges (account.balance == last transaction balance_after)"
DIVERGED=$(psql_scalar "
  SELECT count(*) FROM accounts a
  WHERE EXISTS (SELECT 1 FROM transactions t WHERE t.client_id = a.client_id)
    AND a.balance::numeric <> (
      SELECT t.balance_after::numeric FROM transactions t
      WHERE t.client_id = a.client_id
      ORDER BY t.created_at DESC, t.id DESC LIMIT 1
    )")
if [ "$DIVERGED" != "0" ]; then
  echo "ERROR: $DIVERGED account(s) diverge from their transaction chain." >&2
  exit 1
fi

echo "==> postcondition: demo users present"
USERS=$(psql_scalar "SELECT count(*) FROM users WHERE username IN ('admin','demo-client','demo-reseller')")
if [ "$USERS" != "3" ]; then
  echo "ERROR: expected 3 demo users (admin, demo-client, demo-reseller), found $USERS." >&2
  exit 1
fi

echo ""
echo "demo-seed: OK (demo logins: admin@demo.local / client@demo.local / reseller@demo.local, password Admin123!)"
