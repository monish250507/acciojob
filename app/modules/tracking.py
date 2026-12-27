"""Live tracking: ETA maths, per-order Redis metadata, one shared Redis subscriber per process, and the SSE endpoint."""
import asyncio
import json
import time
from collections import defaultdict

import orjson
from fastapi import APIRouter, Depends, Header, Request
from sse_starlette.sse import EventSourceResponse

from ..config import get_settings
from ..db import pool_of
from ..events import channel
from ..geo import haversine_km
from ..security import Principal, current_principal
from . import locations
from . import orders as orders_mod
from . import state_machine as sm

ROAD_FACTOR = 1.3
HANDOFF_S = 180
MIN_SPEED, MAX_SPEED = 8.0, 45.0


def effective_speed(measured_kmh: float | None) -> float:
    d = get_settings().default_speed_kmh
    if not measured_kmh or measured_kmh < 5:
        return d
    return max(MIN_SPEED, min(MAX_SPEED, 0.5 * d + 0.5 * measured_kmh))   # blend: GPS speed is noisy


def estimate(status: str, rider: tuple[float, float] | None, pickup: tuple[float, float], drop: tuple[float, float],
             measured_kmh: float | None = None) -> dict | None:
    """Seconds until delivery. None when it is meaningless (cancelled, or nobody assigned yet)."""
    if status == sm.DELIVERED:
        return {"seconds": 0, "distance_km": 0.0, "phase": "delivered"}
    if status == sm.CANCELLED or rider is None:
        return None
    v = effective_speed(measured_kmh)
    to_drop = haversine_km(*pickup, *drop) * ROAD_FACTOR
    if status == sm.PICKED_UP:
        km, extra, phase = haversine_km(*rider, *drop) * ROAD_FACTOR, 0, "to_customer"
    else:
        to_pickup = haversine_km(*rider, *pickup) * ROAD_FACTOR
        km, extra, phase = to_pickup + to_drop, HANDOFF_S, "to_restaurant"
    return {"seconds": int(round(km / v * 3600 + extra)), "distance_km": round(km, 2), "phase": phase}


async def sync(redis, o) -> None:
    """Mirror just enough of an order into Redis for the ping path (no Postgres on the hot path)."""
    key = f"ometa:{o['id']}"
    rid = o["rider_id"]
    async with redis.pipeline(transaction=False) as p:
        if o["status"] in sm.TERMINAL:
            p.delete(key)
            if rid:
                p.srem(f"rider:{rid}:orders", o["id"])
        else:
            p.hset(key, mapping={"status": o["status"], "rider": rid or "", "plat": o["pickup_lat"], "plng": o["pickup_lng"],
                                 "dlat": o["drop_lat"], "dlng": o["drop_lng"]})
            p.expire(key, 6 * 3600)
            if rid:
                p.sadd(f"rider:{rid}:orders", o["id"])
        await p.execute()


async def current_eta(redis, order_id: str) -> dict | None:
    m = await redis.hgetall(f"ometa:{order_id}")
    if not m or not m.get("rider"):
        return None
    h = await redis.hgetall(f"rider:{m['rider']}")
    if not h or "lat" not in h:
        return None
    return estimate(m["status"], (float(h["lat"]), float(h["lng"])), (float(m["plat"]), float(m["plng"])),
                    (float(m["dlat"]), float(m["dlng"])), float(h.get("speed", 0) or 0))


async def on_location(app, rider_id: str, lat: float, lng: float, res: dict) -> None:
    r = app.state.redis
    oids = await r.smembers(f"rider:{rider_id}:orders")
    for oid in oids:
        m = await r.hgetall(f"ometa:{oid}")
        if not m:
            continue
        eta = estimate(m["status"], (lat, lng), (float(m["plat"]), float(m["plng"])), (float(m["dlat"]), float(m["dlng"])), res.get("speed_kmh"))
        await r.publish(channel(oid), orjson.dumps({"id": 0, "type": "rider.location", "order_id": oid, "at": int(time.time() * 1000),
                                                    "data": {"lat": lat, "lng": lng, "eta": eta}}))


class Hub:
    """One Redis connection per API process; fans messages out to in-process SSE subscribers."""

    def __init__(self, redis):
        self.redis, self.subs, self.task = redis, defaultdict(set), None

    async def start(self):
        self.task = asyncio.create_task(self._run())

    async def stop(self):
        if self.task:
            self.task.cancel()

    async def _run(self):
        while True:
            try:
                ps = self.redis.pubsub(ignore_subscribe_messages=True)
                await ps.psubscribe("order:*")
                while True:
                    msg = await ps.get_message(timeout=1.0)
                    if msg is None:
                        continue
                    oid = msg["channel"].split(":", 1)[1]
                    for q in list(self.subs.get(oid, ())):
                        if q.full():
                            q.get_nowait()          # slow client: drop the oldest, keep the stream live
                        q.put_nowait(msg["data"])
            except asyncio.CancelledError:
                raise
            except Exception:
                await asyncio.sleep(1)               # reconnect

    def subscribe(self, oid: str) -> asyncio.Queue:
        q: asyncio.Queue = asyncio.Queue(maxsize=200)
        self.subs[oid].add(q)
        return q

    def unsubscribe(self, oid: str, q) -> None:
        self.subs[oid].discard(q)
        if not self.subs[oid]:
            self.subs.pop(oid, None)


router = APIRouter(prefix="/api/orders", tags=["tracking"])

PUBLIC_EVENT = {"order.created": "created", "order.status": "status", "order.assigned": "assigned",
                "payment.succeeded": "payment", "payment.failed": "payment", "rider.location": "location",
                "order.unassigned": "delay", "eta": "eta"}


def _sse(event_id, type_, data):
    return {"id": str(event_id), "event": type_, "data": json.dumps(data, default=str)}


@router.get("/{order_id}/track", summary="Server-Sent Events: status, rider location and ETA",
            description="Events: snapshot, created, status, assigned, payment, location (lat,lng,eta), eta, delay. "
                        "Reconnect with Last-Event-ID to replay missed status events. Stream closes after DELIVERED/CANCELLED.")
async def track(order_id: str, request: Request, p: Principal = Depends(current_principal),
                last_event_id: str | None = Header(default=None, alias="Last-Event-ID")):
    pool, redis, hub = pool_of(request), request.app.state.redis, request.app.state.hub
    async with pool.acquire() as c:
        order = await orders_mod._visible(c, order_id, p)
        if p.role == "rider":
            from ..errors import forbidden
            if order["rider_id"] != p.id:
                raise forbidden("Only the assigned rider or the customer may track this order")
    q = hub.subscribe(order_id)   # subscribe BEFORE reading state so nothing is lost in between

    async def stream():
        try:
            since = int(last_event_id) if last_event_id and last_event_id.isdigit() else None
            cur = await pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
            if since is not None:
                for r in await pool.fetch("SELECT id, type, payload, at FROM order_events WHERE order_id=$1 AND id>$2 AND type NOT LIKE 'offer.%' ORDER BY id", order_id, since):
                    yield _sse(r["id"], PUBLIC_EVENT.get(r["type"], r["type"]), {"data": r["payload"], "at": r["at"].isoformat()})
            pos = None
            if cur["rider_id"]:
                pos = await locations.last_position(redis, cur["rider_id"])
            yield _sse(0, "snapshot", {"order": orders_mod.order_json(cur), "rider_position": pos, "eta": await current_eta(redis, order_id)})
            if cur["status"] in sm.TERMINAL:
                return
            while True:
                if await request.is_disconnected():
                    return
                try:
                    raw = await asyncio.wait_for(q.get(), timeout=10)
                except asyncio.TimeoutError:
                    continue
                ev = orjson.loads(raw)
                if ev["type"].startswith("offer."):
                    continue
                yield _sse(ev["id"], PUBLIC_EVENT.get(ev["type"], ev["type"]), {"data": ev["data"], "at": ev.get("at")})
                if ev["type"] in ("order.status", "order.assigned"):
                    eta = await current_eta(redis, order_id)
                    yield _sse(0, "eta", eta)
                if ev["type"] == "order.status" and ev["data"].get("status") in sm.TERMINAL:
                    return
        finally:
            hub.unsubscribe(order_id, q)

    return EventSourceResponse(stream(), ping=15)
