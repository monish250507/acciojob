import hashlib
import json
from decimal import ROUND_HALF_UP, Decimal

import asyncpg
from fastapi import APIRouter, Depends, Header, Request, Response
from pydantic import BaseModel, ConfigDict, Field, model_validator

from .. import events
from ..db import pool_of, tx
from ..errors import AppError, forbidden, not_found
from ..geo import new_id
from ..security import Principal, current_principal, require_roles
from . import state_machine as sm

router = APIRouter(prefix="/api/orders", tags=["orders"])


class Item(BaseModel):
    name: str | None = Field(default=None, max_length=200)
    quantity: int = Field(default=1, ge=1, le=100, alias="qty")
    price: Decimal = Field(default=Decimal("0"), ge=0, le=Decimal("100000"))

    model_config = ConfigDict(extra="allow", populate_by_name=True)


class LatLng(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class OrderIn(BaseModel):
    model_config = ConfigDict(extra="ignore")
    restaurant_id: str = Field(min_length=1, max_length=64)
    items: list[Item] = Field(min_length=1, max_length=100)
    total: Decimal | None = Field(default=None, ge=0, le=Decimal("10000000"))
    delivery: LatLng | None = None

    @model_validator(mode="before")
    @classmethod
    def _flex_location(cls, v):
        # Accept several spellings of the delivery point so clients need not guess.
        if isinstance(v, dict) and "delivery" not in v:
            for k in ("delivery_location", "location", "drop", "address"):
                if isinstance(v.get(k), dict) and "lat" in v[k]:
                    v = {**v, "delivery": v[k]}
                    break
            else:
                if "delivery_lat" in v and "delivery_lng" in v:
                    v = {**v, "delivery": {"lat": v["delivery_lat"], "lng": v["delivery_lng"]}}
        return v


def money(x: Decimal) -> Decimal:
    return x.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


def order_json(r: asyncpg.Record | dict) -> dict:
    return {
        "id": r["id"], "status": r["status"], "payment_status": r["payment_status"],
        "total": float(r["total"]), "customer_id": r["customer_id"], "restaurant_id": r["restaurant_id"],
        "rider_id": r["rider_id"], "items": r["items"],
        "pickup": {"lat": r["pickup_lat"], "lng": r["pickup_lng"]},
        "drop": {"lat": r["drop_lat"], "lng": r["drop_lng"]},
        "unassigned": r["unassigned"], "delay_reason": r["delay_reason"],
        "created_at": r["created_at"].isoformat(),
        "ready_at": r["ready_at"].isoformat() if r["ready_at"] else None,
        "delivered_at": r["delivered_at"].isoformat() if r["delivered_at"] else None,
    }


def request_hash(body: OrderIn) -> str:
    canon = json.dumps(body.model_dump(mode="json", by_alias=False), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canon.encode()).hexdigest()


@router.post("", status_code=201, summary="Create an order (requires Idempotency-Key header)")
async def create_order(
    body: OrderIn, request: Request, response: Response,
    idempotency_key: str = Header(default=None, alias="Idempotency-Key", min_length=1, max_length=200),
    p: Principal = Depends(require_roles("customer", "admin")),
):
    if not idempotency_key:
        raise AppError(400, "IDEMPOTENCY_KEY_REQUIRED", "Idempotency-Key header is required")
    pool = pool_of(request)
    rhash = request_hash(body)
    oid = new_id("ord")

    async with tx(pool) as c:
        # Concurrent duplicates block here on the primary key until the first commits.
        inserted = await c.fetchval(
            "INSERT INTO idempotency_keys(key, user_id, request_hash, status_code, body) VALUES($1,$2,$3,0,'{}'::jsonb) "
            "ON CONFLICT (key, user_id) DO NOTHING RETURNING key", idempotency_key, p.id, rhash)
        if inserted is None:
            prev = await c.fetchrow("SELECT request_hash, status_code, body FROM idempotency_keys WHERE key=$1 AND user_id=$2", idempotency_key, p.id)
            if prev["request_hash"] != rhash:
                raise AppError(422, "IDEMPOTENCY_KEY_REUSED", "This Idempotency-Key was used with a different request body")
            response.headers["Idempotent-Replay"] = "true"
            response.status_code = prev["status_code"]
            return prev["body"]

        resto = await c.fetchrow("SELECT id, lat, lng FROM users WHERE id=$1 AND role='restaurant'", body.restaurant_id)
        if not resto:
            raise not_found("Restaurant", "RESTAURANT_NOT_FOUND")
        customer = await c.fetchrow("SELECT lat, lng FROM users WHERE id=$1", p.id)
        if body.delivery:
            dlat, dlng = body.delivery.lat, body.delivery.lng
        elif customer and customer["lat"] is not None:
            dlat, dlng = customer["lat"], customer["lng"]
        else:
            raise AppError(422, "DELIVERY_LOCATION_REQUIRED", "Provide delivery {lat,lng} (customer has no saved location)")

        computed = sum((i.price * i.quantity for i in body.items), Decimal("0"))
        total = money(body.total if body.total is not None else computed)
        items = [i.model_dump(mode="json", by_alias=False) for i in body.items]
        row = await c.fetchrow(
            "INSERT INTO orders(id, customer_id, restaurant_id, total, items, pickup_lat, pickup_lng, drop_lat, drop_lng) "
            "VALUES($1,$2,$3,$4,$5::jsonb,$6,$7,$8,$9) RETURNING *",
            oid, p.id, body.restaurant_id, total, items, resto["lat"], resto["lng"], dlat, dlng)
        out = order_json(row)
        ev = await events.record(c, oid, "order.created", {"status": "PLACED", "total": out["total"]})
        await c.execute("UPDATE idempotency_keys SET status_code=201, body=$3::jsonb WHERE key=$1 AND user_id=$2",
                        idempotency_key, p.id, json.loads(json.dumps(out)))
    await events.flush(pool, request.app.state.redis, [ev])
    return out


async def _visible(c, order_id: str, p: Principal) -> asyncpg.Record:
    r = await c.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
    if not r:
        raise not_found("Order", "ORDER_NOT_FOUND")
    ok = (p.role == "admin" or r["customer_id"] == p.id or r["restaurant_id"] == p.id or r["rider_id"] == p.id)
    if not ok and p.role == "rider":
        ok = bool(await c.fetchval("SELECT 1 FROM offers WHERE order_id=$1 AND rider_id=$2 LIMIT 1", order_id, p.id))
    if not ok:
        raise forbidden("You cannot view this order")
    return r


@router.get("/{order_id}", summary="Get an order")
async def get_order(order_id: str, request: Request, p: Principal = Depends(current_principal)):
    async with pool_of(request).acquire() as c:
        r = await _visible(c, order_id, p)
    return order_json(r)


class StatusIn(BaseModel):
    status: str
    reason: str | None = Field(default=None, max_length=300)

    @model_validator(mode="after")
    def _upper(self):
        self.status = self.status.strip().upper()
        return self


async def apply_transition(c: asyncpg.Connection, order_id: str, to: str, actor: sm.Actor,
                           reason: str | None = None, *, system: bool = False) -> tuple[asyncpg.Record, str, list[int]]:
    """Run inside a transaction. Locks the order row, validates, writes, records events.
    Returns (order_row, 'NOOP'|'APPLY', event_ids). Callers flush events and run side effects after commit."""
    row = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", order_id)
    if not row:
        raise not_found("Order", "ORDER_NOT_FOUND")
    if system:  # internal callers (payment webhook) act as admin
        actor = sm.Actor(actor.id, "admin")
    outcome = sm.check_transition(dict(row), to, actor)
    if outcome == "NOOP":
        return row, outcome, []

    col = sm.timestamp_column(to)
    sets = ["status=$2", "version=version+1"] + ([f"{col}=now()"] if col else [])
    args: list = [order_id, to]
    if to == sm.CANCELLED:
        args.append(reason)
        sets.append(f"cancel_reason=${len(args)}")
        if row["payment_status"] == "PAID":
            sets.append("payment_status='REFUNDED'")
    new = await c.fetchrow(
        f"UPDATE orders SET {', '.join(sets)} WHERE id=$1 AND status='{row['status']}' RETURNING *", *args)
    if new is None:  # cannot happen under FOR UPDATE; defensive
        raise AppError(409, "CONCURRENT_UPDATE", "Order changed concurrently, retry")

    ids = [await events.record(c, order_id, "order.status", {"status": to, "from": row["status"], "by": actor.role, "reason": reason})]
    if to == sm.CANCELLED:
        cancelled = await c.fetch(
            "UPDATE offers SET status='CANCELLED', resolved_at=now() WHERE order_id=$1 AND status='PENDING' RETURNING id, rider_id", order_id)
        for o in cancelled:
            ids.append(await events.record(c, order_id, "offer.cancelled", {"offer_id": o["id"], "rider_id": o["rider_id"]}))
    return new, outcome, ids


async def after_commit(request: Request, order: asyncpg.Record, outcome: str, ids: list[int]) -> None:
    await events.flush(request.app.state.pool, request.app.state.redis, ids)
    from . import tracking
    await tracking.sync(request.app.state.redis, order)
    if outcome == "APPLY" and order["status"] == sm.READY:
        d = getattr(request.app.state, "dispatcher", None)
        if d is not None:
            await d.enqueue_dispatch(order["id"], tag="first")


@router.post("/{order_id}/status", summary="Move an order to a new status")
async def set_status(order_id: str, body: StatusIn, request: Request, p: Principal = Depends(current_principal)):
    async with tx(pool_of(request)) as c:
        order, outcome, ids = await apply_transition(c, order_id, body.status, sm.Actor(p.id, p.role), body.reason)
    await after_commit(request, order, outcome, ids)
    return order_json(order)
