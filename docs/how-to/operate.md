# How to operate msgswitch

Day-2 tasks: check health, read logs, find metrics, respond to common
failures. Deploy steps live in [deploy-production.md](deploy-production.md).

## Health

Every Go service exposes, on its HTTP/metrics port:

| Endpoint | Meaning |
|---|---|
| `/health` | aggregate health (used by Compose healthchecks and HAProxy) |
| `/health/live` | process is up (restart if failing) |
| `/health/ready` | process can serve (dependencies reachable) |
| `/metrics` | Prometheus exposition |

From the host, the fast path is HAProxy: `curl -f http://localhost:8080/health`
(client), `:8081` (admin), `:8082` (portal). For the full picture run
`scripts/healthcheck.sh` from the checkout (checks postgres, redis,
pipeline, gateways, monitoring, caddy).

## Logs

With the `monitoring` profile, Promtail ships container logs to Loki; Grafana
(`:3001`) has the dashboards and a Loki datasource pre-provisioned. Without
the profile, use plain container logs:

```bash
docker compose -f deployments/docker-compose.yml logs -f pipeline-sender
docker compose -f deployments/docker-compose.yml logs --since 10m portal-gateway
```

Log lines are structured (level, component, message); `DBG` level appears
when `LOG_LEVEL=debug`.

## Metrics and alerts

- `deployments/configs/prometheus.yml` scrapes the services; the rule set
  under `deployments/configs/prometheus/rules/` and Alertmanager
  (`configs/alertmanager/`) ship SMTP routing — fill the
  `ALERTMANAGER_SMTP_*` env in production.
- Grafana dashboards live in `deployments/configs/grafana/dashboards/`
  (overview, pipeline, provider health, load-test baselines).

## Common failures

| Symptom | Likely cause / action |
|---|---|
| Service restarts, logs show DB connect errors | postgres or pgbouncer unhealthy: `docker compose ... ps`, check `pgbouncer` first (pipeline stages connect through it); `docker compose ... restart pgbouncer` |
| Messages stuck in `queued` | pipeline not processing: check `pipeline-router/sender/status/persist` health and Kafka (`docker compose logs kafka`); in the demo the SIMULATOR provider answers in ms — a stall means the pipeline, not the provider |
| «tarification rejected» status | the destination prefix resolved to an operator without an active tariff plan/period — add tariffs for that operator (admin console → tarification) |
| Portal 502 | portal-gateway or portal-frontend unhealthy — `docker compose ... ps portal-gateway portal-frontend`, then logs |
| Let's Encrypt loop (prod) | DNS for the domain doesn't point at the host yet; Caddy retries — fix DNS, then `docker compose ... restart caddy` |
| Migrations dirty (`migrate` refuses) | a migration failed halfway: inspect the error, fix the cause, then `scripts/migrate.sh force <last-good-version>` **only** after understanding the state — force is a repair tool, not a step |
| Redis flush needed after fixture reload | only on a shared stand with `SMS_DEMO_TARGET=stand`; the demo project's Redis is its own |

## Rate limits and provider throughput

Provider `throughput_per_second` and the system defaults (migration
`000058`) govern outbound pacing; the sender binds synchronously to every
**active** provider at start — keep unreachable providers deactivated or
startup will wait on their timeouts.
