# The 10-minute demo tour

A hands-on tutorial: bring up a disposable demo stack, look around the
portal, send a real message through the built-in simulator, and watch the
billing ledger move. Nothing here touches any other stack or data — the demo
runs as its own Compose project.

## 0. Bring the demo up

Requirements: Docker with the Compose plugin (≥ 2.24), ~8 GB free RAM.

```bash
git clone https://github.com/magomed-gadzhiev/msgswitch.git
cd msgswitch
make demo-up
```

The first run builds the images (10–30 minutes) and seeds the database; it
prints a summary when done. Later runs are restart-safe and skip seeding.
`make demo-down` removes the whole project — containers, network, volumes.

## 1. Log in

Open <http://localhost:28083>.

| Login | Password | Who |
|---|---|---|
| `client@demo.local` | `Admin123!` | client **Demo-Main** — the data-rich view |
| `admin@demo.local` | `Admin123!` | platform administrator |
| `reseller@demo.local` | `Admin123!` | reseller (Network mode) console |

![Login](../assets/screenshots/login.png)

Log in as `client@demo.local`.

## 2. Read the dashboard

«Командный центр» shows live platform state for the client:

![Command center](../assets/screenshots/command-center.png)

- **Баланс** — the client's wallet (starts at 100 000 ₽; every message
  charges it per segment).
- **Доставлено за 24ч (%)** — delivery rate from real message statuses.
- **Распределение статусов** — a week of demo traffic: ~85% delivered, the
  rest failed/expired/rejected — deliberately imperfect so charts look real.
- **Топ-5 стран по трафику** — aggregated from the demo message history.
- «Отправить → Быстрая отправка» sends single messages from the UI.

## 3. Send a message and watch it deliver

Either use the portal's «Отправить → Быстрая отправка» page, or the API:

```bash
curl -s -X POST http://localhost:28080/api/v1/sms/send \
  -H "X-API-Key: demo-main-key-001" -H "Content-Type: application/json" \
  -d '{"source":"Demo","destination":"79851234567","text":"Hello from the demo!"}'
```

The response carries `message_id` and `status: queued`. The message flows
through the pipeline (router → sender → status → persist) to the built-in
**simulator provider**, which answers with a delivery receipt in ~50 ms.
Poll the status or just open «Сообщения» in the portal — your message sits
at the top with «Доставлено» and its cost:

![Messages](../assets/screenshots/messages.png)

## 4. Watch the money move

- «Финансы» shows the balance and the transaction ledger — a `charge` row
  (0.40 ₽/segment for the demo tariff) appears for the message you sent,
  and the dashboard balance drops by the same amount.
- The per-message cost detail lives in «Аналитика → Детализация»
  (`tarification_log`).

## 5. What to try next

- «Рассылки»: demo campaigns in every lifecycle state (completed, paused,
  scheduled, draft, cancelled — none running, so nothing sends by itself).
- «Контакты»: two contact lists with attributes, tags and completed imports.
- Log in as `admin@demo.local` for the admin console (clients, providers,
  routes, tarification) or `reseller@demo.local` for the reseller's
  Network mode.
- «Интеграции → API-ключи» — the client's API keys (the quickstart key is
  `demo-main-key-001`).

## 6. Tear it down

```bash
make demo-down   # removes containers, network and volumes
```

## Troubleshooting

| Symptom | Cause / fix |
|---|---|
| `make demo-up` fails on `!reset` | Compose is older than 2.24 — upgrade the plugin. |
| Port 28080–28083 busy | Another demo is already running, or something else owns the ports; stop it or edit `deployments/docker-compose.demo.yml`. |
| Portal unreachable right after start | `demo-up` waits for healthchecks; if you started services manually, give the pipeline a minute, then re-run `make demo-up`. |
| Messages stuck in `queued` | The pipeline stages are not healthy: `docker compose -p sms-demo -f deployments/docker-compose.yml -f deployments/docker-compose.demo.yml --env-file deployments/.env.demo ps` |
| Want a lighter demo dataset | `DEMO_MSG_COUNT=2000 make demo-up` (deletes nothing; for an existing project run `make demo-down` first). |
