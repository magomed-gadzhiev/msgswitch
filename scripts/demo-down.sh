#!/usr/bin/env bash
# Remove the demo compose project completely — containers, network, volumes.
# The real stand (deployments project) is never touched.
set -euo pipefail

cd "$(dirname "$0")/../deployments"

if [ ! -f .env.demo ]; then
  echo "demo-down: no .env.demo — demo stack was never created."
  exit 0
fi

docker compose -p sms-demo \
  -f docker-compose.yml -f docker-compose.demo.yml \
  --env-file .env.demo down -v --remove-orphans

echo "demo-down: project sms-demo removed (containers, network, volumes)."
