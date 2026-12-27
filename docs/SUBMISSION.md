# Submission checklist

## Form fields
- **GitHub repository link:** a NEW public repo (created after 21 Dec 12 AM) containing this folder. README.md and ARCHITECTURE.md are in the root.
- **Live link:** `https://<service>.onrender.com` (must stay up until 31 Jan; free plan sleeps: ping /health every 5 min).
- **What you built (limit 600 chars, this is 502):**

> Tomato Live backend: idempotent orders, a signed payment webhook that accepts them, and an arq worker that offers READY orders to the nearest free rider. SSE streams rider location and a live ETA; an LLM support endpoint answers from real order data via tools. FastAPI + Postgres + Redis GEO/Lua; double assignment is blocked by unique indexes, row locks and DB-clock accepts, proven by race tests and a 100-rider/300-order simulator. Next: PostGIS/sharded location store, road-network ETAs, rider app.

## Before you submit
1. Deployed with `EVAL_ENABLED=true` and `WEBHOOK_SECRET=whsec_aiopen_r2_test`.
2. `https://<url>/docs` loads; `GET /health` returns ok.
3. `python scripts/simulate.py --base https://<url> --riders 100 --orders 300 --window 120` prints `INVARIANTS: PASS`.
4. Repo is public; `.env` is not in it (it is in .gitignore).

## Walkthrough answers (one line each; detail in ARCHITECTURE.md)
- **Double assignment:** Postgres is the judge. Partial unique index allows one PENDING offer per order; the rider row is locked while capacity is counted; accept is a conditional UPDATE. Redis only suggests candidates.
- **Accept after the 30 s timeout:** accept runs `UPDATE ... WHERE status='PENDING' AND expires_at > clock_timestamp()` on the database clock; a late accept matches zero rows and returns 409 `OFFER_EXPIRED`, and the order is already offered to the next rider.
- **Location writes scale:** one atomic Lua script per ping (GEO + last-seen + hash) on Redis, no Postgres on the hot path; history is sampled and batch-inserted. Scale out with Redis sharding by city and more API workers.
- **Webhook safety:** HMAC over the raw body, constant-time compare, 5-minute window, event id stored with a unique key so replays do nothing.
