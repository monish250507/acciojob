import asyncio
import json
from datetime import datetime, timedelta, timezone

import fakeredis.aioredis as fr
import pytest

from app.modules import tracking
from app.modules.support import analyze_delay, render_fallback
from tests.conftest import FakeQueue, auth, make_actors, make_ready_order

NOW = datetime(2026, 12, 22, 12, 0, tzinfo=timezone.utc)
P, D = (19.07, 72.87), (19.10, 72.90)


# ---------- ETA ----------
def test_eta_before_pickup_includes_both_legs_and_handoff():
    e = tracking.estimate("READY", (19.06, 72.86), P, D)
    assert e["phase"] == "to_restaurant"
    after = tracking.estimate("PICKED_UP", (19.07, 72.87), P, D)
    assert e["seconds"] > after["seconds"] > 0


def test_eta_shrinks_as_rider_approaches():
    far = tracking.estimate("PICKED_UP", (19.0, 72.8), P, D)["seconds"]
    near = tracking.estimate("PICKED_UP", (19.09, 72.89), P, D)["seconds"]
    assert near < far


def test_eta_none_without_rider_or_when_cancelled_and_zero_when_delivered():
    assert tracking.estimate("READY", None, P, D) is None
    assert tracking.estimate("CANCELLED", (1, 1), P, D) is None
    assert tracking.estimate("DELIVERED", (1, 1), P, D)["seconds"] == 0


def test_eta_speed_is_clamped_and_blended():
    assert tracking.effective_speed(None) == 20
    assert tracking.effective_speed(400) == 45
    assert 20 < tracking.effective_speed(40) < 40
    slow = tracking.estimate("PICKED_UP", (19.0, 72.8), P, D, 2)["seconds"]
    assert slow == tracking.estimate("PICKED_UP", (19.0, 72.8), P, D, None)["seconds"]   # GPS noise below 5 km/h ignored


# ---------- hub fan-out over (fake) Redis pub/sub ----------
async def test_hub_routes_messages_to_the_right_order():
    r = fr.FakeRedis(decode_responses=True)
    hub = tracking.Hub(r)
    await hub.start()
    qa, qb = hub.subscribe("A"), hub.subscribe("B")
    await asyncio.sleep(0.2)
    await r.publish("order:A", "hello")
    got = await asyncio.wait_for(qa.get(), 3)
    assert got == "hello" and qb.empty()
    hub.unsubscribe("A", qa)
    assert "A" not in hub.subs
    await hub.stop()


async def test_sync_tracks_riders_active_orders_and_cleans_up():
    r = fr.FakeRedis(decode_responses=True)
    o = {"id": "o1", "status": "READY", "rider_id": "d1", "pickup_lat": 1, "pickup_lng": 2, "drop_lat": 3, "drop_lng": 4}
    await tracking.sync(r, o)
    assert await r.smembers("rider:d1:orders") == {"o1"} and (await r.hgetall("ometa:o1"))["status"] == "READY"
    await tracking.sync(r, {**o, "status": "DELIVERED"})
    assert await r.smembers("rider:d1:orders") == set() and not await r.exists("ometa:o1")


async def test_location_ping_publishes_eta_to_order_channel():
    from types import SimpleNamespace

    from app.modules.locations import Ping
    r = fr.FakeRedis(decode_responses=True)
    await tracking.sync(r, {"id": "o1", "status": "PICKED_UP", "rider_id": "d1", "pickup_lat": 19.07, "pickup_lng": 72.87, "drop_lat": 19.1, "drop_lng": 72.9})
    app = SimpleNamespace(state=SimpleNamespace(redis=r))
    ps = r.pubsub(ignore_subscribe_messages=True)
    await ps.subscribe("order:o1")
    await ping_and_hook(app, Ping(r))
    msg = None
    for _ in range(20):
        msg = await ps.get_message(timeout=0.2)
        if msg:
            break
    data = json.loads(msg["data"])
    assert data["type"] == "rider.location" and data["data"]["eta"]["seconds"] > 0


async def ping_and_hook(app, ping):
    res = await ping.record("d1", 19.08, 72.88)
    await tracking.on_location(app, "d1", 19.08, 72.88, res)


# ---------- delay analysis (pure) ----------
def row(**kw):
    base = dict(status="PLACED", payment_status="PENDING", rider_id=None, created_at=NOW - timedelta(minutes=1),
                accepted_at=None, ready_at=None)
    return {**base, **kw}


NO = {"expired": 0, "declined": 0, "pending": 0}


def test_unpaid_order_flagged_only_after_sla():
    assert analyze_delay(row(), NO, None, None, NOW)["is_late"] is False
    a = analyze_delay(row(created_at=NOW - timedelta(minutes=5)), NO, None, None, NOW)
    assert a["is_late"] and a["reason"] == "PAYMENT_DELAY"


def test_restaurant_prep_delay():
    a = analyze_delay(row(status="ACCEPTED", payment_status="PAID", accepted_at=NOW - timedelta(minutes=30)), NO, None, None, NOW)
    assert a["reason"] == "RESTAURANT_PREP" and a["is_late"]


def test_no_rider_available_includes_offer_evidence():
    a = analyze_delay(row(status="READY", ready_at=NOW - timedelta(minutes=4)), {"expired": 3, "declined": 1, "pending": 0}, None, None, NOW)
    assert a["reason"] == "NO_RIDER_AVAILABLE" and "3 offers lapsed" in a["evidence"][0]


def test_rider_offline_and_travel():
    r = row(status="PICKED_UP", rider_id="d1", created_at=NOW - timedelta(minutes=20))
    assert analyze_delay(r, NO, False, 600, NOW)["reason"] == "RIDER_OFFLINE"
    assert analyze_delay(r, NO, True, 600, NOW)["is_late"] is False
    old = row(status="PICKED_UP", rider_id="d1", created_at=NOW - timedelta(minutes=70))
    assert analyze_delay(old, NO, True, 600, NOW)["reason"] == "RIDER_TRAVEL"


def test_terminal_orders_are_not_late():
    assert analyze_delay(row(status="DELIVERED"), NO, None, None, NOW)["is_late"] is False


def test_fallback_answer_states_the_real_status_only():
    order = {"status": "READY", "payment_status": "PAID"}
    ans = render_fallback("where is my order?", order, {"is_late": False, "evidence": []}, {"rider_assigned": False}, None)
    assert "ready" in ans.lower() and "finding a rider" in ans
    late = render_fallback("why is it late?", order, {"is_late": True, "evidence": ["no rider for 200s"]}, {"rider_assigned": False}, None)
    assert "no rider for 200s" in late


def test_support_requires_customer_token(client):
    assert client.post("/api/support/ask", json={"question": "where is my order?"}).status_code == 401
    from app.security import create_token
    t = create_token("r1", "rider")
    assert client.post("/api/support/ask", json={"question": "hi"}, headers={"Authorization": f"Bearer {t}"}).status_code == 403


# ---------- integration (needs Postgres + Redis) ----------
@pytest.mark.db
async def test_support_never_invents_status_and_is_scoped_to_owner(live):
    a = await make_actors(live, riders=1, customers=2)
    live.app.state.queue = FakeQueue()
    o = await make_ready_order(live, a)
    r = await live.post("/api/support/ask", json={"question": "where is my order?", "order_id": o["id"]}, headers=auth(a["customers"][0]))
    j = r.json()
    assert r.status_code == 200 and j["status"] == "READY" and "ready" in j["answer"].lower()
    stranger = await live.post("/api/support/ask", json={"question": "where?", "order_id": o["id"]}, headers=auth(a["customers"][1]))
    assert stranger.status_code == 403
    missing = await live.post("/api/support/ask", json={"question": "where?", "order_id": "ord_nope"}, headers=auth(a["customers"][0]))
    assert missing.status_code == 404
