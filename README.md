# Tomato Live: order dispatch and live tracking backend

FastAPI + PostgreSQL + Redis + arq. Orders are paid by signed webhook, dispatched by an async worker to the nearest free rider with no double assignment, and tracked live over SSE with an ETA. Design details and trade-offs: [ARCHITECTURE.md](ARCHITECTURE.md).

- API docs (Swagger): `/docs` · OpenAPI JSON: `/openapi.json` · health: `/health`
- Error format everywhere: `{"error": {"code", "message", "details", "request_id"}}`

## Features at a glance
- **Auth/roles:** customer, restaurant, rider, admin (JWT), Pydantic validation, one error format.
- **State machine:** PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED plus cancellation rules. Illegal moves return 409 `ILLEGAL_TRANSITION`, repeats are no-ops, and order creation is idempotent.
- **Locations:** Redis GEO plus a last-seen set, updated by one atomic Lua script with stale-ping and teleport guards. Riders silent for 60 s are offline.
- **Dispatch:** an arq worker offers READY orders to the nearest free rider (2 → 4 → 8 km radius). The rider has 30 s to accept, then it moves to the next rider. Postgres guarantees no double assignment and never more orders than a rider's capacity.
- **Payments:** HMAC webhook, constant-time compare, 5-minute window, event-id dedupe. An order is accepted only after payment succeeds.
- **Tracking:** SSE with live rider position, status and an ETA that updates.
- **AI support:** `/api/support/ask` answers from real order data through tool calls (LLM via OpenRouter or Anthropic, template fallback with no key) and classifies delay reasons for ops.
- **Bonus:** rate limiting (429 + `Retry-After`), surge-aware ranking, same-route batching of two orders.

## Run locally
```bash
docker compose up --build          # api on :8000, worker, postgres, redis
python -m venv .venv && .venv/Scripts/pip install -r requirements.txt   # for tests/simulator
python scripts/simulate.py --base http://localhost:8000 --riders 100 --orders 300 --window 120
```
Environment: `DATABASE_URL`, `REDIS_URL`, `JWT_SECRET` (32+ chars), `WEBHOOK_SECRET` (`whsec_aiopen_r2_test` for the evaluator), `EVAL_ENABLED=true` to expose `/api/eval/actors`, optional `OPENROUTER_API_KEY` (model via `OPENROUTER_MODEL`, default `anthropic/claude-haiku-5.5`) or `ANTHROPIC_API_KEY`, `RATE_LIMIT_PER_MINUTE` (default 120, 0 = off). Two processes: API (`ROLE` unset) and worker (`ROLE=worker`).

## Contract
| Method | Path | Who |
|---|---|---|
| POST | `/api/auth/register`, `/api/auth/login` | public (admin needs `ADMIN_SIGNUP_CODE`) |
| POST | `/api/orders` (header `Idempotency-Key` required) | customer |
| GET | `/api/orders/{id}` | customer, restaurant, assigned rider, admin |
| POST | `/api/orders/{id}/status` `{"status": "READY"}` | per transition rules |
| POST | `/api/riders/{id}/location` `{"lat","lng","ts?"}` | that rider |
| GET | `/api/riders/{id}/offers` → `{"offers":[{"offer_id","order_id",...}]}` | that rider |
| POST | `/api/riders/{id}/offers/{offerId}/accept` · `/decline` | that rider |
| GET | `/api/orders/{id}/track` (SSE) | customer / admin / assigned rider |
| POST | `/api/payments/webhook` | provider (HMAC signature) |
| POST | `/api/support/ask` `{"question","order_id?"}` | customer |
| POST | `/api/eval/actors` | test hook, only if `EVAL_ENABLED=true` |

Order body: `{"restaurant_id", "items":[{"name","qty","price"}], "total?", "delivery?":{"lat","lng"}}`. `total` defaults to the sum of items; delivery defaults to the customer's saved location. Order JSON includes `id`, `status`, `total`.

**Order flow:** create (PLACED, unpaid) → payment webhook succeeds → ACCEPTED → restaurant sets READY → dispatch offers it → rider accepts → PICKED_UP → DELIVERED. Cancellation: customer in PLACED/ACCEPTED, restaurant until pickup, admin until pickup.

**Webhook:** `X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`. Bad or old signature → 401. Replayed event id → 200 `{"status":"duplicate"}`, no effect. Amount mismatch or unknown order → 200 `ignored` (no retry storm), order untouched.

**Tracking (SSE):** `GET /api/orders/{id}/track` sends `snapshot`, then `status`, `assigned`, `payment`, `location` (`lat,lng,eta`), `eta`. Reconnect with `Last-Event-ID` to replay missed events. Closes after DELIVERED/CANCELLED. Use `curl -N -H "Authorization: Bearer $T" .../track`.

## Deploy (Render, free plan)
`render.yaml` is a blueprint: one Docker web service (API + dispatch worker in the same process via `INLINE_WORKER=true`), free Postgres and free Key Value (Redis).
1. Push the repo to GitHub, then in Render choose **New → Blueprint** and pick the repo.
2. When asked, set `OPENROUTER_API_KEY` (optional; without it support answers use the template).
3. After deploy, open `https://<service>.onrender.com/docs`.

Free-plan caveats: the web service sleeps after ~15 min idle (point an uptime monitor at `/health` every 5 min), and free Postgres is deleted after 30 days. For production, use paid plans and run the worker separately (`ROLE=worker`, drop `INLINE_WORKER`).

## Load simulator
`python scripts/simulate.py --base <url> --riders 100 --orders 300 --window 120` creates the actors, moves 100 riders, pays orders with signed webhooks and checks the invariants (no double assignment, no capacity violation). Local result: 0 violations, READY → accepted p50 1.0 s, p95 1.7 s.

## Tests
```bash
.venv/Scripts/python -m pytest -q                 # unit + fakeredis tests, no services needed
TEST_DATABASE_URL=postgresql://postgres:tomato@localhost:5432/tomato_test TEST_REDIS_URL=redis://localhost:6379/1 \
  .venv/Scripts/python -m pytest -q               # also runs the Postgres/Redis integration + race tests
python scripts/check_sql.py                       # offline SQL syntax check
```
The integration suite DROPS the `public` schema of `TEST_DATABASE_URL`; point it at a throwaway database. Last full run: 86 passed.
