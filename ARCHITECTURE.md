# Architecture

```
clients ──HTTP──> API (FastAPI, N workers) ──SQL──> PostgreSQL  (source of truth)
                     │  ▲                             ▲
            enqueue  │  │ SSE fan-out                 │ conditional UPDATEs, row locks
                     ▼  │                             │
                   Redis: GEO + last-seen, pub/sub, arq queue, rate limits
                     ▲
        Worker (arq): dispatch_order, expire_offer, 5 s sweeper
```
One image, two roles (`ROLE=api|worker`). Modules under `app/modules`: `auth`, `orders` + `state_machine`, `payments`, `locations`, `dispatch`, `tracking`, `support`, `eval_hooks`.

## Principles
1. **Postgres decides, Redis suggests.** Redis finds nearby riders; every assignment is a conditional write in Postgres.
2. **Everything is idempotent and repairable.** Queue jobs can be duplicated or lost; a 5 s sweeper re-kicks READY orders without a live offer, expires overdue offers and republishes unpublished events.
3. **Events via outbox.** State change and its `order_events` row commit together; publish to Redis happens after commit.

## Order state machine
`PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED`, plus `CANCELLED`. `payment_status` is a separate field. Rules live in one table (`RULES`) with role + ownership checks and guards (ACCEPTED needs PAID, PICKED_UP needs a rider). Repeating the current status is a 200 no-op; any other illegal move is 409 `ILLEGAL_TRANSITION` listing the allowed next states. The order row is locked `FOR UPDATE` during a transition. Cancelling cancels live offers; cancelling a paid order marks it REFUNDED.

Idempotent create: `(Idempotency-Key, user)` row is inserted in the same transaction as the order; concurrent duplicates wait on the primary key, then get the stored response. Same key with a different body → 422.

## Locations (M3)
Pings never touch Postgres. A Lua script atomically: drops stale/out-of-order pings (client `ts`), flags teleports (>150 km/h vs last trusted fix; accepted after 3 consecutive strikes), then writes `GEOADD riders:geo`, `ZADD riders:seen`, `HSET rider:{id}`. Suspect riders are removed from the geo set until a sane ping. Offline = no accepted ping for 60 s: dispatch filters by `seen` immediately, the sweeper removes them. History is sampled (15 s or 50 m) into an in-memory buffer and batch-inserted. Scale: ~20k pings/s for 100k riders is a few thousand Redis ops/s per shard; shard `riders:geo` by city/H3 cell if needed.

## Dispatch (M4): how double assignment is prevented
- READY enqueues `dispatch_order`. It reads candidates from Redis (radius 2 → 4 → 8 km), ranks by `distance + 0.3 × current load`, skips riders that recently declined or lapsed.
- **Offer = capacity reservation.** In one transaction: lock the rider row, lock the order row, require `active orders + PENDING offers < capacity`, insert the offer.
- Partial unique indexes: one `PENDING` offer per order and one `ACCEPTED` offer per order. The database refuses a second.
- Lock order is always rider → order, so offer / accept / cancel cannot deadlock.
- **Accept** and **expire** are conditional updates on `status='PENDING' AND expires_at <(>) clock_timestamp()`. Exactly one wins. `clock_timestamp()` (not `now()`) so lock waits cannot make a stale offer look fresh.
- **Accept after the 30 s timeout** → 409 `OFFER_EXPIRED`, even if the expiry job has not run yet. The expiry job then flips it and the next rider is offered.
- Decline endpoint moves on immediately. After 120 s without a rider the order is flagged `unassigned` for ops but keeps retrying (every 3 s) until 30 min.

## Payments (M6)
Raw body → strict header parse → constant-time compare of every `v1` (rotation) → ±300 s tolerance. Then one transaction: insert `payment_events(event_id)`; on conflict return `duplicate`. Amount must equal the order total. Success sets PAID and applies PLACED → ACCEPTED through the state machine. A payment for a cancelled order is refunded, never resurrected.

## Tracking (M5)
Per-process `Hub` holds one Redis `PSUBSCRIBE order:*` and fans out to in-memory queues, so 10k viewers do not mean 10k Redis connections. On each ping, the API reads the rider's active orders from Redis (`rider:{id}:orders`, `ometa:{order}`), computes the ETA and publishes. ETA = road distance (haversine × 1.3) ÷ blended speed (default 20 km/h blended with measured, clamped 8–45) + 3 min handoff before pickup, split by phase.

## AI support (M7)
`/api/support/ask` always computes facts from the DB (status, deterministic delay analysis, rider/ETA). With `OPENROUTER_API_KEY` (or `ANTHROPIC_API_KEY`) Claude phrases the answer using read-only tools that enforce ownership; the system prompt forbids anything not in tool results, and the response also returns the DB `status`/`delay_reason` so it can be checked. No key or API failure → template answer from the same facts. Delay reasons: PAYMENT_DELAY, RESTAURANT_PREP, NO_RIDER_AVAILABLE, RIDER_OFFLINE, RIDER_TRAVEL, ON_TIME, OTHER (`/api/support/classify/{id}`, `/api/admin/delay-reasons`).

## Trade-offs / next
Sequential offers add up to 30 s per lapse (decline mitigates); rate limiting is a fixed window; ETA ignores real roads. Next: batching two orders per rider, surge pricing, offers pushed to riders over SSE/FCM, Kafka for the event log, H3 sharding.

## Bonus: surge-aware assignment and route batching
Only the *ranking* of candidates changed; the safety layers (rider lock, partial unique indexes, capacity under lock) are untouched, so ranking can never cause a double assignment.
- **Surge:** `surge = READY orders waiting / free nearby riders`. At `>= 1.5` the load penalty is dropped, so riders with spare capacity are used before orders queue. Offers report the surge value.
- **Batching:** a rider who already accepted a not-yet-picked-up order whose pickup is within 0.7 km and drop within 2 km of the new order gets a 1 km discount, so two orders share one route (capacity still enforced).
- Unit tests: `tests/test_bonus_dispatch.py`. Simulator after the change: 100 riders / 300 orders, 0 double assignments, READY→accepted p50 1.0 s, p95 1.7 s.
