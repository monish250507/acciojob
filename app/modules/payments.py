import hashlib
import hmac
import time
from decimal import Decimal, InvalidOperation

from fastapi import APIRouter, Request
from pydantic import BaseModel, ValidationError

from ..config import get_settings
from ..db import pool_of, tx
from ..errors import AppError, unauthorized
from . import orders as orders_mod
from . import state_machine as sm

router = APIRouter(prefix="/api/payments", tags=["payments"])


def sign(secret: str, t: int, raw: bytes) -> str:
    return hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()


def verify_signature(raw: bytes, header: str | None, secret: str, now: float, tolerance: int) -> None:
    """Raises AppError(401) unless the header is a fresh, valid HMAC of '<t>.<raw body>'."""
    if not header:
        raise unauthorized("Missing X-Signature header", "SIGNATURE_MISSING")
    t_val, sigs = None, []
    for part in header.split(","):
        k, _, v = part.strip().partition("=")
        if k == "t":
            t_val = v
        elif k == "v1":
            sigs.append(v)
    try:
        t = int(t_val)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        raise unauthorized("Malformed X-Signature header", "SIGNATURE_MALFORMED")
    if not sigs:
        raise unauthorized("Malformed X-Signature header", "SIGNATURE_MALFORMED")
    expected = sign(secret, t, raw)
    # compare against every supplied v1 (supports secret rotation), always constant-time
    ok = False
    for s in sigs:
        ok |= hmac.compare_digest(s.lower().encode(), expected.encode())
    if not ok:
        raise unauthorized("Signature does not match", "SIGNATURE_INVALID")
    if abs(now - t) > tolerance:
        raise unauthorized("Signature timestamp outside tolerance", "SIGNATURE_EXPIRED")


class EventData(BaseModel):
    order_id: str
    amount: Decimal | None = None


class WebhookIn(BaseModel):
    id: str
    type: str
    data: EventData


def _same_amount(a: Decimal | None, total: Decimal) -> bool:
    try:
        return a is not None and Decimal(a).quantize(Decimal("0.01")) == Decimal(total).quantize(Decimal("0.01"))
    except (InvalidOperation, ValueError):
        return False


@router.post("/webhook", summary="Mock payment provider webhook (HMAC-signed)")
async def webhook(request: Request):
    s = get_settings()
    raw = await request.body()  # must be the untouched bytes: the signature covers them
    verify_signature(raw, request.headers.get("x-signature"), s.webhook_secret, time.time(), s.webhook_tolerance_seconds)
    try:
        ev = WebhookIn.model_validate_json(raw)
    except ValidationError as e:
        raise AppError(400, "INVALID_EVENT", "Signed body is not a valid event", {"errors": e.errors(include_url=False, include_context=False)})

    pool = pool_of(request)
    phash = hashlib.sha256(raw).hexdigest()
    ids: list[int] = []
    result: dict
    order_after = None
    async with tx(pool) as c:
        fresh = await c.fetchval(
            "INSERT INTO payment_events(event_id, order_id, type, status, payload_hash) VALUES($1,$2,$3,'RECEIVED',$4) "
            "ON CONFLICT (event_id) DO NOTHING RETURNING event_id", ev.id, ev.data.order_id, ev.type, phash)
        if fresh is None:
            return {"status": "duplicate", "event_id": ev.id}

        async def done(status: str, body: dict):
            await c.execute("UPDATE payment_events SET status=$2 WHERE event_id=$1", ev.id, status)
            return body

        order = await c.fetchrow("SELECT * FROM orders WHERE id=$1 FOR UPDATE", ev.data.order_id)
        if order is None:
            result = await done("IGNORED", {"status": "ignored", "reason": "unknown_order"})
        elif ev.type == "payment.succeeded":
            if not _same_amount(ev.data.amount, order["total"]):
                result = await done("IGNORED", {"status": "ignored", "reason": "amount_mismatch"})
            elif order["payment_status"] in ("PAID", "REFUNDED"):
                result = await done("IGNORED", {"status": "ignored", "reason": "already_paid"})
            elif order["status"] == sm.CANCELLED:
                # money arrived for an order that was cancelled: mock-refund, never resurrect it
                await c.execute("UPDATE orders SET payment_status='REFUNDED' WHERE id=$1", order["id"])
                result = await done("PROCESSED", {"status": "refunded", "reason": "order_cancelled"})
            else:
                await c.execute("UPDATE orders SET payment_status='PAID' WHERE id=$1", order["id"])
                ids.append(await orders_mod.events.record(c, order["id"], "payment.succeeded", {"amount": float(order["total"])}))
                order_after, outcome, more = await orders_mod.apply_transition(
                    c, order["id"], sm.ACCEPTED, sm.Actor("payment-provider", "admin"), "payment succeeded", system=True)
                ids += more
                result = await done("PROCESSED", {"status": "processed", "order_status": order_after["status"]})
        elif ev.type == "payment.failed":
            if order["payment_status"] == "PENDING":
                await c.execute("UPDATE orders SET payment_status='FAILED' WHERE id=$1", order["id"])
                ids.append(await orders_mod.events.record(c, order["id"], "payment.failed", {}))
            result = await done("PROCESSED", {"status": "processed"})
        else:
            result = await done("IGNORED", {"status": "ignored", "reason": "unsupported_type"})

    await orders_mod.events.flush(pool, request.app.state.redis, ids)
    return result
