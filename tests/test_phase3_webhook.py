import json
import time

import pytest

from app.errors import AppError
from app.modules.payments import sign, verify_signature
from tests.conftest import auth, make_actors

SECRET = "whsec_aiopen_r2_test"


def header(raw: bytes, t=None, secret=SECRET):
    t = int(time.time()) if t is None else t
    return f"t={t},v1={sign(secret, t, raw)}"


def check(raw, hdr, now=None):
    try:
        verify_signature(raw, hdr, SECRET, now or time.time(), 300)
    except AppError as e:
        return e.code
    return "OK"


BODY = json.dumps({"id": "evt_1", "type": "payment.succeeded", "data": {"order_id": "o", "amount": 10}}).encode()


def test_valid_signature_accepted():
    assert check(BODY, header(BODY)) == "OK"


def test_forged_signature_rejected():
    assert check(BODY, header(BODY, secret="whsec_wrong")) == "SIGNATURE_INVALID"


def test_tampered_body_rejected():
    h = header(BODY)
    assert check(BODY.replace(b"10", b"99"), h) == "SIGNATURE_INVALID"


def test_missing_and_malformed_headers():
    assert check(BODY, None) == "SIGNATURE_MISSING"
    assert check(BODY, "garbage") == "SIGNATURE_MALFORMED"
    assert check(BODY, "t=abc,v1=ff") == "SIGNATURE_MALFORMED"
    assert check(BODY, "t=123") == "SIGNATURE_MALFORMED"


def test_old_timestamp_rejected_even_if_signature_valid():
    old = int(time.time()) - 3600
    assert check(BODY, header(BODY, t=old)) == "SIGNATURE_EXPIRED"


def test_future_timestamp_rejected():
    assert check(BODY, header(BODY, t=int(time.time()) + 3600)) == "SIGNATURE_EXPIRED"


def test_rotation_second_v1_accepted():
    t = int(time.time())
    good = sign(SECRET, t, BODY)
    assert check(BODY, f"t={t},v1={'0' * 64},v1={good}") == "OK"


def test_signature_covers_raw_bytes_not_parsed_json():
    reformatted = json.dumps(json.loads(BODY), indent=2).encode()
    assert check(reformatted, header(BODY)) == "SIGNATURE_INVALID"


def test_forged_webhook_http_401_no_infra_needed(client):
    r = client.post("/api/payments/webhook", content=BODY, headers={"X-Signature": header(BODY, secret="nope"), "content-type": "application/json"})
    assert r.status_code == 401 and r.json()["error"]["code"] == "SIGNATURE_INVALID"


def post_event(live, evt, hdr=None):
    raw = json.dumps(evt).encode()
    return live.post("/api/payments/webhook", content=raw, headers={"X-Signature": hdr or header(raw), "content-type": "application/json"})


async def new_order(live, total=50):
    a = await make_actors(live)
    c, r = a["customers"][0], a["restaurants"][0]
    o = (await live.post("/api/orders", headers={**auth(c), "Idempotency-Key": "k"},
                         json={"restaurant_id": r["id"], "items": [{"name": "x", "price": total}]})).json()
    return a, o


@pytest.mark.db
async def test_payment_accepts_order_and_replay_is_noop(live):
    a, o = await new_order(live)
    evt = {"id": "evt_a", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 50}}
    r = await post_event(live, evt)
    assert r.status_code == 200 and r.json()["order_status"] == "ACCEPTED"
    got = (await live.get(f"/api/orders/{o['id']}", headers=auth(a["customers"][0]))).json()
    assert got["status"] == "ACCEPTED" and got["payment_status"] == "PAID"
    again = await post_event(live, evt)
    assert again.json()["status"] == "duplicate"
    assert await live.app.state.pool.fetchval("SELECT count(*) FROM order_events WHERE type='order.status' AND payload->>'status'='ACCEPTED'") == 1


@pytest.mark.db
async def test_parallel_replays_process_once(live):
    import asyncio
    a, o = await new_order(live)
    evt = {"id": "evt_p", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 50}}
    rs = await asyncio.gather(*[post_event(live, evt) for _ in range(15)])
    assert sorted(r.json()["status"] for r in rs).count("processed") == 1


@pytest.mark.db
async def test_amount_mismatch_and_unknown_order_do_not_accept(live):
    a, o = await new_order(live)
    r = await post_event(live, {"id": "e1", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 1}})
    assert r.json()["reason"] == "amount_mismatch"
    r = await post_event(live, {"id": "e2", "type": "payment.succeeded", "data": {"order_id": "ord_nope", "amount": 1}})
    assert r.json()["reason"] == "unknown_order"
    got = (await live.get(f"/api/orders/{o['id']}", headers=auth(a["customers"][0]))).json()
    assert got["status"] == "PLACED"


@pytest.mark.db
async def test_payment_for_cancelled_order_refunds_not_resurrects(live):
    a, o = await new_order(live)
    await live.post(f"/api/orders/{o['id']}/status", json={"status": "CANCELLED"}, headers=auth(a["customers"][0]))
    r = await post_event(live, {"id": "e3", "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": 50}})
    assert r.json()["status"] == "refunded"
    got = (await live.get(f"/api/orders/{o['id']}", headers=auth(a["customers"][0]))).json()
    assert got["status"] == "CANCELLED" and got["payment_status"] == "REFUNDED"
