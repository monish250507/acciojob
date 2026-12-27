import os

import pytest

os.environ.setdefault("JWT_SECRET", "test-secret-test-secret-test-secret-123")
os.environ.setdefault("EVAL_ENABLED", "true")


@pytest.fixture
def client():
    from fastapi.testclient import TestClient

    from app.main import create_app
    with TestClient(create_app(init_resources=False), raise_server_exceptions=False) as c:
        yield c


# ---- real-infrastructure fixtures (skipped unless TEST_DATABASE_URL and TEST_REDIS_URL are set) ----
def _have_infra() -> bool:
    return bool(os.environ.get("TEST_DATABASE_URL") and os.environ.get("TEST_REDIS_URL"))


def pytest_collection_modifyitems(config, items):
    if _have_infra():
        return
    skip = pytest.mark.skip(reason="needs TEST_DATABASE_URL and TEST_REDIS_URL (PostgreSQL + Redis)")
    for item in items:
        if "db" in item.keywords:
            item.add_marker(skip)


@pytest.fixture
async def live():
    """Full app on real Postgres + Redis, driven in-process over ASGI. Fresh schema each test."""
    import httpx

    from app.config import get_settings
    from app.db import create_pool, init_schema
    from app.main import create_app
    from app.redis_client import create_redis

    os.environ["DATABASE_URL"] = os.environ["TEST_DATABASE_URL"]
    os.environ["REDIS_URL"] = os.environ["TEST_REDIS_URL"]
    get_settings.cache_clear()
    app = create_app(init_resources=False)
    app.state.pool = await create_pool(os.environ["TEST_DATABASE_URL"])
    await app.state.pool.execute("DROP SCHEMA public CASCADE; CREATE SCHEMA public;")
    await init_schema(app.state.pool)
    app.state.redis = create_redis(os.environ["TEST_REDIS_URL"])
    await app.state.redis.flushdb()
    app.state.queue = None
    from app.modules import tracking
    from app.modules.locations import Ping
    app.state.ping = Ping(app.state.redis)
    app.state.loc_buffer = []

    async def _on_loc(rider_id, lat, lng, res):
        await tracking.on_location(app, rider_id, lat, lng, res)
    app.state.on_location = _on_loc
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app), base_url="http://t") as client:
        client.app = app
        yield client
    await app.state.pool.close()
    await app.state.redis.aclose()


async def make_actors(client, riders=0, restaurants=1, customers=1, capacity=2, near=(19.07, 72.87)):
    r = await client.post("/api/eval/actors", json={"riders": riders, "restaurants": restaurants, "customers": customers,
                                                   "near": {"lat": near[0], "lng": near[1]}, "rider_capacity": capacity})
    assert r.status_code == 200, r.text
    return r.json()


def auth(actor) -> dict:
    return {"Authorization": f"Bearer {actor['token']}"}


class FakeQueue:
    """Stands in for arq in tests: records jobs; tests run the dispatcher functions directly."""
    def __init__(self):
        self.jobs = []

    async def enqueue_job(self, name, *args, **kw):
        self.jobs.append((name, args, kw))


async def make_ready_order(live, actors, customer_idx=0, restaurant_idx=0, price=50, key=None):
    """Create -> pay (signed webhook) -> restaurant marks READY. Returns the order dict (READY)."""
    import json
    import time
    import uuid

    from app.modules.payments import sign
    c, r = actors["customers"][customer_idx], actors["restaurants"][restaurant_idx]
    o = (await live.post("/api/orders", headers={**auth(c), "Idempotency-Key": key or uuid.uuid4().hex},
                         json={"restaurant_id": r["id"], "items": [{"name": "x", "price": price}]})).json()
    raw = json.dumps({"id": "evt_" + o["id"], "type": "payment.succeeded", "data": {"order_id": o["id"], "amount": price}}).encode()
    t = int(time.time())
    pr = await live.post("/api/payments/webhook", content=raw, headers={"X-Signature": f"t={t},v1={sign('whsec_aiopen_r2_test', t, raw)}"})
    assert pr.status_code == 200, pr.text
    rr = await live.post(f"/api/orders/{o['id']}/status", json={"status": "READY"}, headers=auth(r))
    assert rr.status_code == 200, rr.text
    return rr.json()
