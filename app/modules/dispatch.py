"""Dispatch: offer READY orders to the nearest free rider, one live offer per order.

Correctness lives in PostgreSQL, not Redis (Redis only proposes candidates):
  1. offers_one_pending_per_order / offers_one_accepted_per_order partial unique indexes
  2. lock order is always rider row -> order row, so accept/offer/cancel cannot deadlock
  3. capacity = active orders + PENDING offers, counted while holding the rider row lock
  4. accept and expire are conditional UPDATEs judged on the database clock (clock_timestamp()),
     so exactly one of them can win a race, and a late accept is refused.
Every step is idempotent, so duplicate or lost queue jobs are harmless; cron sweepers repair lost jobs.
"""
import time
from datetime import timedelta

import asyncpg
from fastapi import APIRouter, Depends, Request

from .. import events
from ..config import get_settings
from ..db import pool_of
from ..errors import AppError, conflict, forbidden, not_found
from ..geo import haversine_km, new_id
from ..security import Principal, require_roles
from . import locations
from . import state_machine as sm

LOAD_WEIGHT = 0.3          # km of "distance" charged per order a rider already carries
UNASSIGNED_FLAG_AFTER_S = 120
GIVE_UP_AFTER_S = 1800
RETRY_EVERY_S = 3
BATCH_PICKUP_KM = 0.7      # a carried, not-yet-picked-up order this close to the new pickup ...
BATCH_DROP_KM = 2.0        # ... and dropping this close to the new drop makes the two one route
BATCH_BONUS_KM = 1.0       # score discount for such a rider (bonus: batching two orders on one route)
SURGE_RATIO = 1.5          # waiting READY orders per free nearby rider at which we call it a surge
COOLDOWN_S = 60            # a rider who declined/let an offer lapse is skipped for this long


def surge_factor(waiting_orders: int, free_riders: int) -> float:
    """Demand/supply ratio around an order. >= SURGE_RATIO means riders are scarce."""
    return waiting_orders / max(free_riders, 1)


def batch_bonus(carried: list[dict], pickup: tuple[float, float], drop: tuple[float, float]) -> float:
    """Score discount (km) if the rider already has an accepted order, not yet picked up, on the same route."""
    for c in carried:
        if (haversine_km(c["pickup_lat"], c["pickup_lng"], *pickup) <= BATCH_PICKUP_KM
                and haversine_km(c["drop_lat"], c["drop_lng"], *drop) <= BATCH_DROP_KM):
            return BATCH_BONUS_KM
    return 0.0


def rank_score(km: float, load: int, surge: float, bonus: float) -> float:
    """Lower is better. Under surge, stop penalising busy riders so spare capacity is used before orders wait."""
    load_weight = 0.0 if surge >= SURGE_RATIO else LOAD_WEIGHT
    return km + load_weight * load - bonus


class Dispatcher:
    def __init__(self, pool: asyncpg.Pool, redis, queue):
        self.pool, self.redis, self.queue = pool, redis, queue
        self.s = get_settings()

    # ---------------------------------------------------------------- queue helpers
    async def enqueue_dispatch(self, order_id: str, delay: float = 0, tag: str | None = None) -> None:
        if self.queue is None:
            return
        jid = f"dispatch:{order_id}:{tag if tag is not None else int(time.time() // max(RETRY_EVERY_S, 1))}"
        await self.queue.enqueue_job("dispatch_order", order_id, _job_id=jid, _defer_by=timedelta(seconds=delay) if delay else None)

    async def enqueue_expiry(self, offer_id: str) -> None:
        if self.queue is not None:
            await self.queue.enqueue_job("expire_offer", offer_id, _job_id=f"expire:{offer_id}",
                                         _defer_by=timedelta(seconds=self.s.offer_ttl_seconds + 0.5))

    # ---------------------------------------------------------------- dispatch
    async def dispatch(self, order_id: str) -> dict:
        o = await self.pool.fetchrow(
            "SELECT id, status, rider_id, pickup_lat, pickup_lng, drop_lat, drop_lng, dispatch_attempts, unassigned, "
            "EXTRACT(EPOCH FROM (clock_timestamp() - COALESCE(ready_at, created_at))) AS waited FROM orders WHERE id=$1", order_id)
        if o is None or o["status"] != sm.READY or o["rider_id"] is not None:
            return {"result": "skip"}
        if await self.pool.fetchval("SELECT 1 FROM offers WHERE order_id=$1 AND status='PENDING'", order_id):
            return {"result": "offer_pending"}   # its expiry job (or the sweeper) re-triggers us
        waited = float(o["waited"])
        if waited > GIVE_UP_AFTER_S:
            return {"result": "gave_up"}
        if waited > UNASSIGNED_FLAG_AFTER_S and not o["unassigned"]:
            await self.pool.execute("UPDATE orders SET unassigned=true WHERE id=$1 AND rider_id IS NULL", order_id)
            ev = await self._event(order_id, "order.unassigned", {"waited_s": int(waited)})
            await events.flush(self.pool, self.redis, [ev])

        radii = self.s.dispatch_radii_km
        radius = radii[min(int(o["dispatch_attempts"]), len(radii) - 1)] if waited < 20 else radii[-1]
        cands = await locations.nearby(self.redis, o["pickup_lat"], o["pickup_lng"], radius)
        if not cands:
            await self.pool.execute("UPDATE orders SET dispatch_attempts = dispatch_attempts + 1 WHERE id=$1", order_id)
            await self.enqueue_dispatch(order_id, delay=RETRY_EVERY_S)
            return {"result": "no_candidates", "radius_km": radius}

        ids = [c[0] for c in cands]
        load_rows = await self.pool.fetch(
            "SELECT r.id, "
            " (SELECT count(*) FROM orders x WHERE x.rider_id=r.id AND x.status IN ('READY','PICKED_UP')) "
            " + (SELECT count(*) FROM offers f WHERE f.rider_id=r.id AND f.status='PENDING') AS load, r.capacity "
            "FROM riders r WHERE r.id = ANY($1::text[])", ids)
        info = {r["id"]: (int(r["load"]), int(r["capacity"])) for r in load_rows}
        recent_bad = {r["rider_id"] for r in await self.pool.fetch(
            "SELECT DISTINCT rider_id FROM offers WHERE order_id=$1 AND status IN ('EXPIRED','DECLINED') "
            "AND resolved_at > clock_timestamp() - make_interval(secs => $2)", order_id, float(COOLDOWN_S))}
        carried: dict[str, list[dict]] = {}
        for r in await self.pool.fetch(
                "SELECT rider_id, pickup_lat, pickup_lng, drop_lat, drop_lng FROM orders "
                "WHERE rider_id = ANY($1::text[]) AND status='READY'", ids):
            carried.setdefault(r["rider_id"], []).append(dict(r))
        free = [i for i, _ in cands if i in info and info[i][0] < info[i][1] and i not in recent_bad]
        waiting = await self.pool.fetchval("SELECT count(*) FROM orders WHERE status='READY' AND rider_id IS NULL")
        surge = surge_factor(int(waiting), len(free))
        here, there = (o["pickup_lat"], o["pickup_lng"]), (o["drop_lat"], o["drop_lng"])
        ranked = sorted(
            ((rank_score(km, info[i][0], surge, batch_bonus(carried.get(i, []), here, there)), i, km) for i, km in cands
             if i in free), key=lambda t: t[0])
        if not ranked:
            await self.enqueue_dispatch(order_id, delay=RETRY_EVERY_S)
            return {"result": "no_free_rider"}

        for _score, rider_id, km in ranked[:8]:
            offer = await self._try_offer(order_id, rider_id)
            if offer == "order_gone":
                return {"result": "skip"}
            if isinstance(offer, dict):
                await self.enqueue_expiry(offer["id"])
                return {"result": "offered", "rider_id": rider_id, "offer_id": offer["id"], "distance_km": round(km, 3), "surge": round(surge, 2)}
            if offer == "raced":   # someone else already holds the live offer for this order
                return {"result": "offer_pending"}
        await self.enqueue_dispatch(order_id, delay=RETRY_EVERY_S)
        return {"result": "no_free_rider"}

    async def _event(self, order_id: str, type_: str, payload: dict) -> int:
        async with self.pool.acquire() as c:
            return await events.record(c, order_id, type_, payload)

    async def _try_offer(self, order_id: str, rider_id: str):
        try:
            async with self.pool.acquire() as c:
                async with c.transaction():
                    rider = await c.fetchrow("SELECT capacity FROM riders WHERE id=$1 FOR UPDATE", rider_id)        # lock 1: rider
                    order = await c.fetchrow("SELECT status, rider_id FROM orders WHERE id=$1 FOR UPDATE", order_id)  # lock 2: order
                    if rider is None or order is None or order["status"] != sm.READY or order["rider_id"] is not None:
                        return "order_gone"
                    load = await c.fetchval(
                        "SELECT (SELECT count(*) FROM orders WHERE rider_id=$1 AND status IN ('READY','PICKED_UP')) "
                        "+ (SELECT count(*) FROM offers WHERE rider_id=$1 AND status='PENDING')", rider_id)
                    if load >= rider["capacity"]:
                        return "full"
                    oid = new_id("off")
                    row = await c.fetchrow(
                        "INSERT INTO offers(id, order_id, rider_id, expires_at) "
                        "VALUES($1,$2,$3, clock_timestamp() + make_interval(secs => $4)) RETURNING id, expires_at",
                        oid, order_id, rider_id, float(self.s.offer_ttl_seconds))
                    await c.execute("UPDATE orders SET dispatch_attempts = dispatch_attempts + 1 WHERE id=$1", order_id)
                    ev = await events.record(c, order_id, "offer.created", {"offer_id": oid, "rider_id": rider_id})
        except asyncpg.UniqueViolationError:
            return "raced"
        await events.flush(self.pool, self.redis, [ev])
        return dict(row)

    # ---------------------------------------------------------------- expiry / decline
    async def expire(self, offer_id: str) -> dict:
        row = await self.pool.fetchrow(
            "UPDATE offers SET status='EXPIRED', resolved_at=clock_timestamp() "
            "WHERE id=$1 AND status='PENDING' AND expires_at <= clock_timestamp() RETURNING order_id, rider_id", offer_id)
        if row is None:
            return {"result": "noop"}   # accepted, declined, cancelled, or not yet due
        ev = await self._event(row["order_id"], "offer.expired", {"offer_id": offer_id, "rider_id": row["rider_id"]})
        await events.flush(self.pool, self.redis, [ev])
        await self.enqueue_dispatch(row["order_id"], tag=f"x{offer_id}")
        return {"result": "expired", "order_id": row["order_id"]}

    async def expire_overdue(self) -> int:
        rows = await self.pool.fetch(
            "SELECT id FROM offers WHERE status='PENDING' AND expires_at < clock_timestamp() - interval '1 second' LIMIT 200")
        for r in rows:
            await self.expire(r["id"])
        return len(rows)

    async def recover_stalled(self) -> int:
        """READY orders with no rider and no live offer (lost job, crashed worker): kick dispatch again."""
        rows = await self.pool.fetch(
            "SELECT o.id FROM orders o WHERE o.status='READY' AND o.rider_id IS NULL "
            "AND COALESCE(o.ready_at, o.created_at) < clock_timestamp() - interval '4 seconds' "
            "AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.status='PENDING') LIMIT 500")
        for r in rows:
            await self.enqueue_dispatch(r["id"])
        return len(rows)

    async def decline(self, offer_id: str, rider_id: str) -> dict:
        row = await self.pool.fetchrow(
            "UPDATE offers SET status='DECLINED', resolved_at=clock_timestamp() "
            "WHERE id=$1 AND rider_id=$2 AND status='PENDING' RETURNING order_id", offer_id, rider_id)
        if row is None:
            raise conflict("OFFER_NOT_PENDING", "Offer is no longer pending")
        ev = await self._event(row["order_id"], "offer.declined", {"offer_id": offer_id, "rider_id": rider_id})
        await events.flush(self.pool, self.redis, [ev])
        await self.enqueue_dispatch(row["order_id"], tag=f"d{offer_id}")
        return {"status": "declined"}

    # ---------------------------------------------------------------- accept
    async def accept(self, offer_id: str, rider_id: str) -> dict:
        offer = await self.pool.fetchrow("SELECT order_id, rider_id, status FROM offers WHERE id=$1", offer_id)
        if offer is None or offer["rider_id"] != rider_id:
            raise not_found("Offer", "OFFER_NOT_FOUND")
        order_id = offer["order_id"]
        ids: list[int] = []
        async with self.pool.acquire() as c:
            async with c.transaction():
                await c.fetchrow("SELECT 1 FROM riders WHERE id=$1 FOR UPDATE", rider_id)          # lock 1: rider
                order = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)   # lock 2: order
                won = await c.fetchval(
                    "UPDATE offers SET status='ACCEPTED', resolved_at=clock_timestamp() "
                    "WHERE id=$1 AND rider_id=$2 AND status='PENDING' AND expires_at > clock_timestamp() RETURNING id",
                    offer_id, rider_id)
                if won is None:
                    cur = await c.fetchval("SELECT status FROM offers WHERE id=$1", offer_id)
                    if cur == "ACCEPTED":                       # client retry of a successful accept
                        return {"status": "accepted", "order_id": order_id, "replay": True}
                    code = {"EXPIRED": "OFFER_EXPIRED", "PENDING": "OFFER_EXPIRED", "CANCELLED": "OFFER_CANCELLED",
                            "DECLINED": "OFFER_DECLINED"}.get(cur, "OFFER_NOT_PENDING")
                    raise conflict(code, "Offer can no longer be accepted", offer_status=cur)
                assigned = await c.fetchval(
                    "UPDATE orders SET rider_id=$2, version=version+1 "
                    "WHERE id=$1 AND rider_id IS NULL AND status='READY' RETURNING id", order_id, rider_id)
                if assigned is None:
                    raise conflict("ORDER_NOT_AVAILABLE", "Order was cancelled or already assigned", order_status=order["status"])
                ids.append(await events.record(c, order_id, "offer.accepted", {"offer_id": offer_id, "rider_id": rider_id}))
                ids.append(await events.record(c, order_id, "order.assigned", {"rider_id": rider_id}))
        await events.flush(self.pool, self.redis, ids)
        from . import tracking
        await tracking.sync(self.redis, await self.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id))
        return {"status": "accepted", "order_id": order_id}


# ------------------------------------------------------------------ HTTP
router = APIRouter(prefix="/api/riders", tags=["offers"])


def _own(p: Principal, rider_id: str):
    if p.role == "rider" and p.id != rider_id:
        raise forbidden("Not your offers")


@router.get("/{rider_id}/offers", summary="Pending offers for this rider")
async def list_offers(rider_id: str, request: Request, p: Principal = Depends(require_roles("rider", "admin"))):
    _own(p, rider_id)
    rows = await pool_of(request).fetch(
        "SELECT f.id AS offer_id, f.order_id, f.expires_at, o.pickup_lat, o.pickup_lng, o.drop_lat, o.drop_lng, o.total "
        "FROM offers f JOIN orders o ON o.id=f.order_id "
        "WHERE f.rider_id=$1 AND f.status='PENDING' AND f.expires_at > clock_timestamp() ORDER BY f.created_at", rider_id)
    return {"offers": [{
        "offer_id": r["offer_id"], "order_id": r["order_id"], "expires_at": r["expires_at"].isoformat(),
        "pickup": {"lat": r["pickup_lat"], "lng": r["pickup_lng"]}, "drop": {"lat": r["drop_lat"], "lng": r["drop_lng"]},
        "total": float(r["total"])} for r in rows]}


@router.post("/{rider_id}/offers/{offer_id}/accept", summary="Accept an offer (409 if expired or taken)")
async def accept_offer(rider_id: str, offer_id: str, request: Request, p: Principal = Depends(require_roles("rider", "admin"))):
    _own(p, rider_id)
    return await request.app.state.dispatcher.accept(offer_id, rider_id)


@router.post("/{rider_id}/offers/{offer_id}/decline", summary="Decline an offer so the next rider is tried at once")
async def decline_offer(rider_id: str, offer_id: str, request: Request, p: Principal = Depends(require_roles("rider", "admin"))):
    _own(p, rider_id)
    return await request.app.state.dispatcher.decline(offer_id, rider_id)
