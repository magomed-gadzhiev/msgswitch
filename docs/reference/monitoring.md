# Monitoring reference

Started with `--profile monitoring` (production: `COMPOSE_PROFILES=monitoring,cms`
in `deployments/.env.prod`).

| Service | Host port | What |
|---|---|---|
| prometheus | 9091 | scrapes every service's `/metrics` |
| grafana | 3001 | dashboards + Loki datasource (pre-provisioned) |
| loki | 3100 | log aggregation |
| promtail | — | ships container logs into Loki |
| alertmanager | — | alert routing (SMTP via `ALERTMANAGER_SMTP_*`) |

Config lives in `deployments/configs/`: `prometheus.yml` (scrape targets),
`prometheus/rules/` (alert rules), `alertmanager/` (routing), `grafana/`
(dashboards + provisioning), `loki/`, `promtail/`.

## Dashboards shipped

`deployments/configs/grafana/dashboards/`: overview, pipeline
bottlenecks, provider health, load-test baseline/live, SRA aggregator,
worker history (kept for legacy data).

## Metrics conventions

- Every Go service exposes `/metrics` (Prometheus format) alongside
  `/health`.
- Notable pipeline metrics: stage batch sizes/latencies, Kafka consumer
  lag, tarification outcomes (`tarification_rejected` among them), DLR
  mapping outcomes.
- `PROMETHEUS_ENV` labels the environment (prod vs sandbox) in production.

## Alerting

Alertmanager routes to the configured SMTP relay. To fire a controlled test
alert, create a temporary alert rule or use the alertmanager API directly
(`POST /api/v2/alerts`) — do not tune production thresholds to test
delivery.
