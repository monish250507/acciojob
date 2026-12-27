import pytest

from app.errors import AppError
from app.modules import state_machine as sm
from app.security import create_token
from tests.conftest import auth, make_actors

A = sm.Actor


def order(**kw):
    base = {"status": "PLACED", "payment_status": "PENDING", "restaurant_id": "r1", "customer_id": "c1", "rider_id": None}
    return {**base, **kw}


def code(fn):
    try:
        fn()
    except AppError as e:
        return e.status, e.code
    return None


# ---------- pure state machine ----------
def test_happy_path_each_step():
    assert sm.check_transition(order(payment_status="PAID"), "ACCEPTED", A("r1", "restaurant")) == "APPLY"
    assert sm.check_transition(order(status="ACCEPTED"), "READY", A("r1", "restaurant")) == "APPLY"
    assert sm.check_transition(order(status="READY", rider_id="d1"), "PICKED_UP", A("d1", "rider")) == "APPLY"
    assert sm.check_transition(order(status="PICKED_UP", rider_id="d1"), "DELIVERED", A("d1", "rider")) == "APPLY"


def test_cannot_accept_before_payment():
    assert code(lambda: sm.check_transition(order(), "ACCEPTED", A("r1", "restaurant"))) == (409, "PAYMENT_REQUIRED")


@pytest.mark.parametrize("frm,to", [
    ("PLACED", "READY"), ("PLACED", "DELIVERED"), ("ACCEPTED", "PICKED_UP"), ("READY", "DELIVERED"),
    ("DELIVERED", "PLACED"), ("DELIVERED", "CANCELLED"), ("CANCELLED", "ACCEPTED"), ("PICKED_UP", "CANCELLED"),
    ("READY", "ACCEPTED"), ("PICKED_UP", "READY")])
def test_illegal_transitions_rejected(frm, to):
    o = order(status=frm, payment_status="PAID", rider_id="d1")
    assert code(lambda: sm.check_transition(o, to, A("r1", "admin"))) == (409, "ILLEGAL_TRANSITION")


def test_illegal_transition_lists_allowed_next():
    try:
        sm.check_transition(order(status="ACCEPTED", payment_status="PAID"), "DELIVERED", A("r1", "restaurant"))
    except AppError as e:
        assert e.details["allowed"] == ["CANCELLED", "READY"]


def test_repeat_of_same_status_is_noop_for_authorised_actor():
    assert sm.check_transition(order(status="READY"), "READY", A("r1", "restaurant")) == "NOOP"


def test_wrong_role_or_stranger_forbidden():
    assert code(lambda: sm.check_transition(order(status="ACCEPTED"), "READY", A("c1", "customer")))[0] == 403
    assert code(lambda: sm.check_transition(order(status="ACCEPTED"), "READY", A("other", "restaurant")))[0] == 403
    assert code(lambda: sm.check_transition(order(status="READY", rider_id="d1"), "PICKED_UP", A("d2", "rider")))[0] == 403


def test_picked_up_needs_a_rider():
    assert code(lambda: sm.check_transition(order(status="READY"), "PICKED_UP", A("x", "admin"))) == (409, "NO_RIDER_ASSIGNED")


def test_cancellation_rules():
    assert sm.check_transition(order(), "CANCELLED", A("c1", "customer")) == "APPLY"
    assert sm.check_transition(order(status="ACCEPTED"), "CANCELLED", A("c1", "customer")) == "APPLY"
    # customers cannot cancel once the kitchen finished
    assert code(lambda: sm.check_transition(order(status="READY"), "CANCELLED", A("c1", "customer"))) == (403, "FORBIDDEN")
    assert sm.check_transition(order(status="READY"), "CANCELLED", A("r1", "restaurant")) == "APPLY"
    assert code(lambda: sm.check_transition(order(status="PICKED_UP", rider_id="d1"), "CANCELLED", A("r1", "restaurant"))) == (409, "ILLEGAL_TRANSITION")


def test_unknown_status_is_validation_error():
    assert code(lambda: sm.check_transition(order(), "TELEPORTED", A("r1", "restaurant")))[0] == 422


# ---------- HTTP surface without infrastructure ----------
def test_create_order_requires_idempotency_key(client):
    t = create_token("c1", "customer")
    r = client.post("/api/orders", headers={"Authorization": f"Bearer {t}"},
                    json={"restaurant_id": "x", "items": [{"name": "a", "price": 1}]})
    assert r.status_code == 400 and r.json()["error"]["code"] == "IDEMPOTENCY_KEY_REQUIRED"


def test_rider_cannot_create_orders(client):
    t = create_token("d1", "rider")
    r = client.post("/api/orders", headers={"Authorization": f"Bearer {t}", "Idempotency-Key": "k"},
                    json={"restaurant_id": "x", "items": [{"name": "a", "price": 1}]})
    assert r.status_code == 403


def test_empty_items_rejected(client):
    t = create_token("c1", "customer")
    r = client.post("/api/orders", headers={"Authorization": f"Bearer {t}", "Idempotency-Key": "k"},
                    json={"restaurant_id": "x", "items": []})
    assert r.status_code == 422


# ---------- integration (needs Postgres + Redis) ----------
@pytest.mark.db
async def test_idempotent_create_returns_same_order(live):
    a = await make_actors(live)
    h = {**auth(a["customers"][0]), "Idempotency-Key": "abc"}
    body = {"restaurant_id": a["restaurants"][0]["id"], "items": [{"name": "pizza", "qty": 2, "price": 100}]}
    r1 = await live.post("/api/orders", json=body, headers=h)
    r2 = await live.post("/api/orders", json=body, headers=h)
    assert r1.status_code == 201 and r2.status_code == 201
    assert r1.json()["id"] == r2.json()["id"] and r1.json()["total"] == 200.0
    assert r2.headers["Idempotent-Replay"] == "true"
    bad = await live.post("/api/orders", json={**body, "items": [{"name": "x", "price": 1}]}, headers=h)
    assert bad.status_code == 422 and bad.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


@pytest.mark.db
async def test_parallel_duplicate_creates_make_one_order(live):
    import asyncio
    a = await make_actors(live)
    h = {**auth(a["customers"][0]), "Idempotency-Key": "race"}
    body = {"restaurant_id": a["restaurants"][0]["id"], "items": [{"name": "p", "price": 5}]}
    rs = await asyncio.gather(*[live.post("/api/orders", json=body, headers=h) for _ in range(20)])
    assert {r.status_code for r in rs} == {201}
    assert len({r.json()["id"] for r in rs}) == 1
    assert await live.app.state.pool.fetchval("SELECT count(*) FROM orders") == 1


@pytest.mark.db
async def test_status_flow_over_http(live):
    a = await make_actors(live)
    cust, rest = a["customers"][0], a["restaurants"][0]
    o = (await live.post("/api/orders", headers={**auth(cust), "Idempotency-Key": "1"},
                         json={"restaurant_id": rest["id"], "items": [{"name": "p", "price": 5}]})).json()
    r = await live.post(f"/api/orders/{o['id']}/status", json={"status": "ACCEPTED"}, headers=auth(rest))
    assert r.status_code == 409 and r.json()["error"]["code"] == "PAYMENT_REQUIRED"
    r = await live.post(f"/api/orders/{o['id']}/status", json={"status": "CANCELLED"}, headers=auth(cust))
    assert r.status_code == 200 and r.json()["status"] == "CANCELLED"
    r = await live.post(f"/api/orders/{o['id']}/status", json={"status": "READY"}, headers=auth(rest))
    assert r.status_code == 409
    other = (await make_actors(live))["customers"][0]
    assert (await live.get(f"/api/orders/{o['id']}", headers=auth(other))).status_code == 403
