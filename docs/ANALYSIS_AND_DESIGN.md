# Tomato Live: analysis and system design (for review)

## 1. What is really being tested

Scoring is 50% live-link tests, 50% a 20-minute AI walkthrough of your code. Mandatory items only count if they work on the **deployed** link. So:

| Priority | Item | Why |
|---|---|---|
| 1 | Dispatch under concurrency (20 pts) | Biggest single block. Their simulator: 100 riders, 300 orders, 2 min, zero double assignment |
| 2 | State machine + idempotency (15) | Easy points if strict |
| 3 | Realtime + ETA (15) | SSE is enough |
| 4 | Location store (10), Webhook (10), AI support (10), API/auth (10), Engineering (10) | Straightforward if designed up front |
| 5 | Bonus (+30) | Rate limiting is cheapest; batching/surge are optional |

Hidden traps in the brief:
- `POST /api/eval/actors` and `GET /api/riders/:id/offers` are **contract**. Keep paths and shapes exactly. Eval endpoint gated by an env flag, which must be ON in your deployment.
- Webhook secret must be exactly `whsec_aiopen_r2_test` on the deployment. Signature is over the **raw body**, so you must not re-serialize JSON before verifying.
- "Only accept the order after payment succeeds": the order exists as PLACED, and payment success is what moves it to ACCEPTED.
- Order JSON must include `id`, `status`, `total`.
- Dispatch must be queue-driven, never inside the HTTP request.
- The host must keep long-lived processes (SSE + worker). Vercel serverless is a poor fit; use Render, Railway or Fly.io.
- Repo must be public, created after the brief unlocked, with README.md and ARCHITECTURE.md.

Ambiguity to settle (my call, document in README): their test flow is probably create order -> sign/send webhook -> order ACCEPTED -> set READY (restaurant token) -> rider gets offer -> accept. I map `payment.succeeded` to PLACED -> ACCEPTED. A restaurant calling `/status` with ACCEPTED while payment is pending is rejected (409).

## 2. Stack (decided: Python + FastAPI)

FastAPI stays. Speed is recovered with libraries, not a framework change:

| Layer | Choice | Reason |
|---|---|---|
| HTTP | FastAPI + Uvicorn (`uvloop`, `httptools`), several workers via Gunicorn | `/docs` and OpenAPI come built in |
| Validation / JSON | Pydantic v2 (Rust core) + `orjson` as default response class | Fast serialization on ping and order paths |
| Database | PostgreSQL via `asyncpg` with hand-written SQL on hot paths (SQLAlchemy Core or none) | Row locks, partial unique indexes, no ORM overhead; migrations with Alembic or plain SQL files |
| Hot state | Redis via `redis.asyncio` (+ `hiredis`) | GEO, pub/sub, rate limits, pipelined ping writes |
| Queue | `arq` (async Redis queue; `_job_id` dedupe, `_defer_by` for the 30 s offer timeout) | Native asyncio, matches FastAPI. Fallback: own Redis ZSET delayed queue |
| Realtime | `sse-starlette` over Redis pub/sub | One subscriber per API process, fan-out in memory |
| Auth | PyJWT (HS256) + FastAPI dependencies for role guards | |
| AI | `anthropic` SDK, tool use, `claude-haiku-5-5` | Deterministic fallback when no key |
| Tests | pytest + pytest-asyncio + httpx + docker-compose Postgres/Redis | Concurrent race tests with `asyncio.gather` |
| Simulator | `scripts/simulate.py` (asyncio + httpx) | |
| Deploy | Render/Railway/Fly: one Docker image, `ROLE=api` and `ROLE=worker` processes | One repo, clear modules |

Speed levers kept in reserve if a bottleneck shows up: more Uvicorn workers, batching location history inserts, Redis pipelining, raw-bytes JSON for pings, `msgspec` for the ping endpoint, caching JWT verification.

Raw webhook body: `await request.body()` before any parsing, then HMAC.

## 3. Architecture

```
 Customer/Restaurant/Rider/Admin (JWT)
            |
      +-----v------+        +-----------+
      |  HTTP API  |------->| PostgreSQL|  orders, offers, riders, payments,
      |  (FastAPI)  |        +-----------+  idempotency_keys, order_events
      +--+---+---+-+              ^
         |   |   | enqueue        |
         |   |   v                |
         |   | +-------+   +------+-------+
         |   | | Redis |<--| Dispatch     |  arq worker  
         |   | | GEO   |   | worker       |  (offer, expire, retry)
         |   | | queue |   +--------------+
         |   | | pubsub|
         |   | +---+---+
         |   |     | pub/sub
         |   +-----v------+
         |   | SSE gateway|--> customer /api/orders/:id/track
         |   +------------+
         +--> Sweeper (offline riders, stuck orders)
```

Modules (folders): `auth`, `orders`, `payments`, `riders` (location + offers), `dispatch`, `tracking` (SSE + ETA), `support` (AI), `eval`, `common` (errors, db, redis).

## 4. Data model (Postgres)

```
users(id, role, name, token_subject)
riders(id, user_id, capacity, status ENUM(OFFLINE,AVAILABLE), last_seen_at)
restaurants(id, user_id, lat, lng)
orders(id, customer_id, restaurant_id, rider_id NULL, status, payment_status,
       total, pickup_lat/lng, drop_lat/lng, version, created_at, ready_at, picked_up_at, delivered_at)
order_items(order_id, name, qty, price)
order_events(id, order_id, type, payload, at)              -- timeline, used by AI support
offers(id, order_id, rider_id, status ENUM(PENDING,ACCEPTED,EXPIRED,DECLINED,CANCELLED),
       expires_at, created_at)
idempotency_keys(key, user_id, request_hash, response_status, response_body, created_at, UNIQUE(key,user_id))
payment_events(event_id PRIMARY KEY, order_id, payload, processed_at)   -- webhook dedupe
rider_location_history(rider_id, lat, lng, at)             -- optional, batched inserts
```

Key constraints (the real double-assignment defence):
- `UNIQUE INDEX offers_one_pending_per_order ON offers(order_id) WHERE status='PENDING'`
- `UNIQUE INDEX offers_one_accepted_per_order ON offers(order_id) WHERE status='ACCEPTED'`
- `orders.rider_id` set only via `UPDATE ... WHERE id=$1 AND rider_id IS NULL AND status='READY'`
- `payment_events.event_id` primary key.

## 5. The hard parts

### 5.1 State machine (M2)

```
PLACED --payment.succeeded--> ACCEPTED --restaurant--> READY --rider--> PICKED_UP --rider--> DELIVERED
PLACED/ACCEPTED --customer or restaurant--> CANCELLED
READY --admin/restaurant--> CANCELLED (releases rider/offers)
PICKED_UP, DELIVERED: no cancel
```
A single transition table `{from: {to: [allowedRoles]}}`. Update with optimistic guard: `UPDATE orders SET status=$to, version=version+1 WHERE id=$id AND status=$from`. Zero rows -> 409 `ILLEGAL_TRANSITION`. Every change appends `order_events` and publishes to Redis.

Rider-driven transitions (PICKED_UP, DELIVERED) require `orders.rider_id = caller`. DELIVERED frees capacity (capacity is derived from active orders, no counter to drift).

### 5.2 Idempotent create

`POST /api/orders` requires `Idempotency-Key`. In one transaction: `INSERT INTO idempotency_keys ... ON CONFLICT DO NOTHING`. If it already exists: same request hash -> return the stored response (same order id); different hash -> 422. Concurrent duplicates serialize on the unique index. Store response with the order in the same transaction.

### 5.3 Location ingestion (M3)

- `POST /api/riders/:id/location` (rider JWT, must match :id): validate, then pipeline in Redis:
  `GEOADD riders:geo lng lat id`, `ZADD riders:seen <now> id`, `HSET rider:{id} lat lng ts`, and `PUBLISH` only if the rider has an active order.
- Fast path never touches Postgres. History is optional: push to a Redis list, flush in batches every few seconds.
- Offline: sweeper every 10 s `ZRANGEBYSCORE riders:seen -inf now-60s`, then `ZREM` from both sets and mark offline. Dispatch also filters by `seen > now-60s` so it is right even between sweeps.
- Scale story for the walkthrough: 100k riders x 1 ping/5 s = 20k writes/s. Redis handles it; shard geo by city/geohash cell; Postgres is not in the hot path.

### 5.4 Dispatch (M4), the 20-point item

Trigger: order -> READY enqueues `dispatch:{orderId}` (arq `_job_id` = orderId, so duplicates collapse).

Worker `dispatch(orderId)`:
1. Load order; if not READY or already has rider -> stop.
2. `GEOSEARCH riders:geo FROMLONLAT restaurant BYRADIUS R km ASC` (R expands 2 -> 4 -> 8 km on retries).
3. Filter: seen within 60 s, not already tried for this order (offers table), then try nearest first.
4. For the candidate, in one transaction:
   - `SELECT ... FROM riders WHERE id=$r FOR UPDATE` (serialises all capacity decisions per rider).
   - `load = count(orders active with rider_id=$r) + count(PENDING offers for rider $r)`; require `load < capacity`.
   - Insert offer PENDING with `expires_at = now()+30s` (unique partial index guarantees one live offer per order; violation -> another worker already did it, exit).
5. Schedule delayed job `expire-offer:{offerId}` at 30 s (+ small jitter). If no candidate: re-enqueue dispatch with backoff (e.g. 5 s) until a max age, then mark UNASSIGNED for ops.
6. Publish `offer.created` (rider can poll `GET /api/riders/:id/offers`).

Accept: `POST /api/riders/:id/offers/:offerId/accept`, one transaction:
```
lock rider row FOR UPDATE
UPDATE offers SET status='ACCEPTED' WHERE id=$o AND rider_id=$r AND status='PENDING' AND expires_at > now()
   -> 0 rows: 409 OFFER_EXPIRED (or already taken)
UPDATE orders SET rider_id=$r WHERE id=$order AND rider_id IS NULL AND status='READY'
   -> 0 rows: rollback, 409 ORDER_ALREADY_ASSIGNED
```
Capacity was already reserved by the pending offer, so accepting cannot exceed it.

Expire job: `UPDATE offers SET status='EXPIRED' WHERE id=$o AND status='PENDING'`; if it changed a row, enqueue next dispatch (excluding that rider). If the rider accepted first, the update changes nothing and the job exits.

**What happens when a rider accepts after the timeout?** The accept's `expires_at > now()` check uses the DB clock, so it fails even if the expire job is late; response 409 `OFFER_EXPIRED`. Whichever update commits first on the offer row wins; the other sees zero rows. This is the expected walkthrough answer.

**How double assignment is prevented (three layers):** (1) at most one PENDING offer per order via partial unique index, (2) conditional `UPDATE orders ... WHERE rider_id IS NULL`, (3) per-rider row lock for capacity. Redis is only a candidate finder, never the authority.

Sequential offers mean latency is up to 30 s per decline. Optional improvement: rider decline endpoint to skip immediately; bonus: offer to top-2 riders with "first accept wins" (the unique accepted index still holds).

### 5.5 Realtime tracking + ETA (M5)

- `GET /api/orders/:id/track` (customer of that order, or admin). SSE headers, `: heartbeat` every 15 s, event ids for `Last-Event-ID` resume.
- Each API process subscribes to Redis channel `order:{id}` on first local subscriber, fans out to its open responses, unsubscribes at zero.
- Events: `snapshot` (on connect: status + last rider position + ETA), `status`, `location`, `eta`.
- ETA: phase-aware. Before pickup: rider -> restaurant -> customer; after pickup: rider -> customer. Distance = haversine x 1.3 road factor; speed = EMA of rider's recent measured speed, default 20 km/h; add 3 min restaurant handoff before pickup. Recompute on each location ping, publish when it changes by >= 15 s. Never negative; monotone smoothing so it does not jump.

### 5.6 Payments webhook (M6)

`POST /api/payments/webhook`:
1. Capture the **raw body** (`await request.body()` in FastAPI).
2. Parse `X-Signature: t=...,v1=...`; reject if missing/malformed (400/401).
3. Reject if `|now - t| > 300 s` (replay of old signed events).
4. `expected = HMAC_SHA256(secret, t + "." + rawBody)`; compare with `crypto.timingSafeEqual` on equal-length buffers.
5. In a transaction: `INSERT INTO payment_events(event_id) ON CONFLICT DO NOTHING`; if not inserted -> return 200 `{duplicate:true}` and do nothing (replay).
6. Verify `data.amount == order.total`; set payment_status=PAID and PLACED -> ACCEPTED, only if still PLACED (a cancelled order stays cancelled; log it).
Forged -> 401; replayed -> 200 no-op (or 409; pick one, document it).

### 5.7 AI support (M7)

`POST /api/support/ask {order_id?, question}` (customer JWT; customers can only ask about their own orders).
- Claude with tools: `get_order(order_id)`, `get_order_timeline(order_id)`, `get_rider_status(order_id)` (position, ETA, last ping age), `list_my_recent_orders()`. Tools enforce ownership server-side, so the model cannot read other users' data.
- System prompt: answer only from tool results; if data is missing say so; never state a status that no tool returned. Return `{answer, sources:[tool calls used], order_status}`; the status field comes from the DB, not the model.
- Delay classification: compute facts (time in each state, offers expired count, rider silence, payment delay), then classify into an enum: `PAYMENT_DELAY | RESTAURANT_PREP | NO_RIDER_AVAILABLE | RIDER_TRAVEL | RIDER_OFFLINE | OTHER` with a short reason. Rules first; LLM label with structured JSON output as second opinion. Expose `GET /api/admin/delay-reasons` and store on the order.
- Fallback when no API key / API fails: deterministic templated answer from the same tools, so the live demo never breaks.

### 5.8 Auth, errors, docs (M1)

- JWT (HS256) with `sub`, `role`, actor id. Role guard middleware per route; ownership checks (customer owns order, restaurant owns its orders, rider matches :id).
- One error shape everywhere: `{"error":{"code":"ILLEGAL_TRANSITION","message":"...","details":{...},"request_id":"..."}}`. Pydantic validation errors map to `VALIDATION_ERROR` 422/400.
- `/docs` Swagger UI + `/openapi.json`.
- `/api/eval/actors` only when `EVAL_ENABLED=true`: creates users + rows, scatters riders and restaurants within a few km of `near`, returns tokens.
- `/health` for the platform.

### 5.9 Bonus order of value

1. Rate limiting (token bucket in Redis, per user/IP, 429 + `Retry-After`): about 1 hour.
2. Surge-aware assignment: score = distance + penalty by rider load, widen radius when open READY orders > free riders: about 2 hours.
3. Batching 2 orders on one route: only if everything else is done (compatible pickups within ~1 km, drop-offs within detour limit; uses capacity 2).

## 6. Testing and tooling

- Integration tests for races (G1): 50 parallel accepts for one order -> exactly one 200; 10 orders dispatched simultaneously against 1 rider with capacity 2 -> never more than 2 assigned; accept racing the expire job; duplicate idempotency-key storm; replayed/forged webhook.
- Simulator script (G2) `scripts/simulate.py`: calls `/api/eval/actors`, spawns 100 riders pinging every 5 s on random walks, auto-accepts offers by polling, posts 200-300 orders, pays them with signed webhooks, drives READY/PICKED_UP/DELIVERED, then asserts invariants (no order with two riders, no rider over capacity, all delivered) and prints p50/p95 time-to-assign. Run it against the live URL before submitting.

## 7. Delivery plan (5 days)

| Day | Goal |
|---|---|
| 1 (Dec 22) | Repo scaffold, DB schema/migrations, auth + roles, error format, `/docs`, eval/actors, deploy "hello" to Render with PG + Redis |
| 2 | Orders, idempotency, state machine, webhook + payments |
| 3 | Location ingestion, geo search, dispatch worker, offers/accept/expire |
| 4 | SSE tracking + ETA, AI support, race tests |
| 5 | Simulator at load, fix bugs, rate limiting, README + ARCHITECTURE.md, rehearse walkthrough |
Buffer: deployed and tested on the live URL every day; do not leave deployment to the end. Free tiers sleep: use a paid/always-on instance for the evaluation window (must stay up until Jan 31).

## 8. Walkthrough cheat sheet

- Double assignment: partial unique index on live offers + conditional UPDATE + per-rider row lock; Redis only finds candidates.
- Accept after timeout: DB-time expiry check in the same statement as the update; 409 `OFFER_EXPIRED`; expire job is idempotent.
- Location writes scale: Redis GEO + sorted set, pipelined, no Postgres in hot path; shard by city; batch history writes.
- Why queue: HTTP returns immediately; retries, backoff, delayed timeout jobs survive restarts.
- Worker crash mid-dispatch: offer row is the state; sweeper re-enqueues READY orders with no live offer.
- What next: Kafka for events, per-city shards, H3 cells, real routing for ETA, rider decline, batching.

## 9. Open decisions

Decided: Python + FastAPI.
Still open (my defaults in brackets): host [Render], bonus scope [rate limiting + surge, batching only if time remains], AI key [use one if you have it, else fallback answers].

## 10. Hardened design v2 (supersedes sections 5.1, 5.3, 5.4, 5.6 where they differ)

### 10.1 State machine
- Two independent fields: `status` (PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED) and `payment_status` (PENDING, PAID, FAILED, REFUNDED). Payment never moves an order backwards.
- One declarative table `TRANSITIONS[(from,to)] -> {roles, guard}`. Guards: ACCEPTED needs `payment_status=PAID`; PICKED_UP/DELIVERED need caller == assigned rider; READY needs the order's restaurant; PICKED_UP needs a rider assigned.
- Cancellation rules: customer may cancel in PLACED/ACCEPTED; restaurant in PLACED/ACCEPTED/READY (not after a rider has picked up); admin anywhere before PICKED_UP. Cancelling a READY order cancels live offers and frees the rider. PICKED_UP, DELIVERED and CANCELLED never cancel. Paid orders that are cancelled become `payment_status=REFUNDED` (mock).
- Idempotent retries: requesting the status the order is already in, by an authorised caller, returns 200 with no new event (clients retry on timeouts). Any other illegal move is 409 `ILLEGAL_TRANSITION` with `allowed` next states in `details`.
- Concurrency: `UPDATE ... WHERE id=$1 AND status=$from` (compare-and-swap). Event row (`order_events`) is written in the same transaction; realtime publish happens after commit. A sweeper republishes recent events, so a crash between commit and publish loses nothing.
- Side effects by transition: READY enqueues dispatch; PICKED_UP/DELIVERED stamp times and free capacity automatically (capacity is derived, not stored).

### 10.2 Location ingestion
- Validate: lat in [-90,90], lng in [-180,180], optional `ts` (client epoch ms), `accuracy`, `heading`, `speed`. Reject silly payloads with 422.
- Ordering: ignore pings older than the last accepted one (out-of-order or retried) with 202 `stale`, so the latest position never regresses. Cap future timestamps (> now+5s are clamped to server time).
- Teleport guard: if implied speed from the previous point exceeds 150 km/h, store but flag `suspect` and do not use for dispatch until the next sane ping.
- Atomicity: one Lua script does stale check + `GEOADD` + `ZADD riders:seen` + `HSET rider:{id}` so there is no half-written state; returns previous position for speed/ETA.
- Online/offline: first ping makes a rider AVAILABLE (if not already on duty); no ping for 60 s makes them OFFLINE; they are excluded from dispatch immediately via `seen` check, and removed by the sweeper. A rider with an active order who goes silent keeps the order but triggers an ops flag after 60 s.
- History: sampled (at most one row per 15 s per rider or 50 m moved) into `rider_location_history` through an in-memory buffer flushed with `COPY`/`executemany`.
- Ping auth: rider token must match `:id`; per-rider rate limit (e.g. 5 per 5 s) to protect Redis.

### 10.3 Dispatch
- Trigger on READY via arq with `_job_id=dispatch:{order}`; also by a recovery sweeper for READY orders with no live offer older than 10 s (covers lost jobs).
- Candidate selection: `GEOSEARCH` within radius (2, 4, 8 km as attempts grow), keep riders seen < 60 s, not suspect, not already tried for this order, with free capacity. Rank by `distance_km + 0.3 * active_load` (nearest wins; load breaks ties and spreads work). Surge: when open READY orders exceed free riders, widen radius sooner and shorten nothing else.
- Reservation: offer insertion is the capacity reservation. In one transaction, lock the rider row, count `active orders + PENDING offers < capacity`, insert the offer. One live offer per order via partial unique index.
- Offer lifecycle: PENDING -> ACCEPTED | EXPIRED | DECLINED | CANCELLED. An arq job at +30 s expires it; expiry and accept are both conditional updates on `status='PENDING' AND expires_at > now()` (DB clock), so exactly one wins.
- Decline endpoint skips to the next rider immediately. Attempt cap (e.g. 10 offers or 10 min) then order flagged `UNASSIGNED` for ops, with backoff retries before that.
- Accept after timeout: 409 `OFFER_EXPIRED`. Accept of an offer for an order already cancelled: 409 `ORDER_NOT_AVAILABLE`.
- Order cancelled while an offer is live: offer set to CANCELLED in the same transaction.
- Fault tolerance: all state in Postgres; workers are stateless; duplicate job runs are harmless because every step is conditional.

### 10.4 Payment webhook
- Verify before parsing: raw bytes, header parsed strictly (`t=` integer, one or more `v1=` hex values to allow secret rotation), `abs(now-t) <= 300`, `hmac.compare_digest`. Failures return 401 with the standard error body and do not touch the database.
- Dedupe: `payment_events(event_id PK, status RECEIVED|PROCESSED|IGNORED, order_id, payload_hash)`. Insert first; on conflict return 200 `{"status":"duplicate"}`. Same id with a different payload hash is logged as suspicious and still 200 no-op.
- Validation after the signature: `type` known (`payment.succeeded`; `payment.failed` handled too, others ignored with 200), `order_id` exists (else 404 after recording event as IGNORED so the provider stops retrying only if you choose 200; I choose 200 `unknown_order` to avoid retry storms), `amount == order.total` (mismatch: mark IGNORED, order stays PLACED, 200 `amount_mismatch`, logged).
- Effect (single transaction with the dedupe insert, so a crash never leaves "event recorded, order untouched"): `payment_status=PAID`, and PLACED -> ACCEPTED via the same state-machine function. Order already CANCELLED: record `PAID` then mark REFUNDED (mock) and stay cancelled.
- A replay with a fresh timestamp but the same event id is caught by dedupe; a replay of an old signed body is caught by the tolerance window.
