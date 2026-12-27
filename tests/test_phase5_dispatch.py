import asyncio

import pytest

from app.modules.dispatch import Dispatcher
from app.modules.locations import Ping
from tests.conftest import FakeQueue, auth, make_actors, make_ready_order

pytestmark = pytest.mark.db   # every test here needs real PostgreSQL + Redis


async def setup(live, riders, restaurants=1, customers=1, capacity=2):
    a = await make_actors(live, riders=riders, restaurants=restaurants, customers=customers, capacity=capacity)
    live.app.state.queue = FakeQueue()
    d = Dispatcher(live.app.state.pool, live.app.state.redis, live.app.state.queue)
    live.app.state.dispatcher = d
    return a, d


async def place(live, a, rider, lat, lng):
    r = await live.post(f"/api/riders/{rider['id']}/location", json={"lat": lat, "lng": lng}, headers=auth(rider))
    assert r.status_code == 200, r.text


async def resto_pos(live, a):
    row = await live.app.state.pool.fetchrow("SELECT lat, lng FROM users WHERE id=$1", a["restaurants"][0]["id"])
    return row["lat"], row["lng"]


async def test_nearest_rider_gets_the_offer(live):
    a, d = await setup(live, riders=3)
    lat, lng = await resto_pos(live, a)
    for rider, off in zip(a["riders"], (0.02, 0.005, 0.01)):
        await place(live, a, rider, lat + off, lng)
    o = await make_ready_order(live, a)
    res = await d.dispatch(o["id"])
    assert res["result"] == "offered" and res["rider_id"] == a["riders"][1]["id"]
    offers = (await live.get(f"/api/riders/{a['riders'][1]['id']}/offers", headers=auth(a["riders"][1]))).json()["offers"]
    assert [x["order_id"] for x in offers] == [o["id"]]
    assert (await live.get(f"/api/riders/{a['riders'][0]['id']}/offers", headers=auth(a["riders"][0]))).json()["offers"] == []


async def test_parallel_dispatch_of_same_order_makes_one_offer(live):
    a, d = await setup(live, riders=10)
    lat, lng = await resto_pos(live, a)
    for i, rider in enumerate(a["riders"]):
        await place(live, a, rider, lat + 0.001 * i, lng)
    o = await make_ready_order(live, a)
    await asyncio.gather(*[d.dispatch(o["id"]) for _ in range(25)])
    assert await live.app.state.pool.fetchval("SELECT count(*) FROM offers WHERE order_id=$1 AND status='PENDING'", o["id"]) == 1


async def test_accept_assigns_and_is_idempotent(live):
    a, d = await setup(live, riders=1)
    lat, lng = await resto_pos(live, a)
    rider = a["riders"][0]
    await place(live, a, rider, lat, lng)
    o = await make_ready_order(live, a)
    res = await d.dispatch(o["id"])
    r1 = await live.post(f"/api/riders/{rider['id']}/offers/{res['offer_id']}/accept", headers=auth(rider))
    r2 = await live.post(f"/api/riders/{rider['id']}/offers/{res['offer_id']}/accept", headers=auth(rider))
    assert r1.status_code == 200 and r2.status_code == 200 and r2.json().get("replay")
    got = (await live.get(f"/api/orders/{o['id']}", headers=auth(a["customers"][0]))).json()
    assert got["rider_id"] == rider["id"]
    # other riders cannot accept someone else's offer
    other = (await make_actors(live, riders=1))["riders"][0]
    assert (await live.post(f"/api/riders/{other['id']}/offers/{res['offer_id']}/accept", headers=auth(other))).status_code == 404


async def test_accept_after_timeout_is_refused_and_order_moves_on(live):
    a, d = await setup(live, riders=2)
    lat, lng = await resto_pos(live, a)
    r0, r1 = a["riders"]
    await place(live, a, r0, lat + 0.001, lng)
    await place(live, a, r1, lat + 0.02, lng)
    o = await make_ready_order(live, a)
    first = await d.dispatch(o["id"])
    assert first["rider_id"] == r0["id"]
    await live.app.state.pool.execute("UPDATE offers SET expires_at = clock_timestamp() - interval '1 second' WHERE id=$1", first["offer_id"])
    late = await live.post(f"/api/riders/{r0['id']}/offers/{first['offer_id']}/accept", headers=auth(r0))
    assert late.status_code == 409 and late.json()["error"]["code"] == "OFFER_EXPIRED"
    assert (await d.expire(first["offer_id"]))["result"] == "expired"
    second = await d.dispatch(o["id"])
    assert second["result"] == "offered" and second["rider_id"] == r1["id"]      # r0 is on cool-down


async def test_accept_racing_expiry_has_exactly_one_winner(live):
    a, d = await setup(live, riders=1)
    lat, lng = await resto_pos(live, a)
    rider = a["riders"][0]
    await place(live, a, rider, lat, lng)
    for _ in range(15):
        o = await make_ready_order(live, a)
        res = await d.dispatch(o["id"])
        await live.app.state.pool.execute("UPDATE offers SET expires_at = clock_timestamp() + interval '30 ms' WHERE id=$1", res["offer_id"])
        await asyncio.sleep(0.02)
        acc, exp = await asyncio.gather(
            live.post(f"/api/riders/{rider['id']}/offers/{res['offer_id']}/accept", headers=auth(rider)), d.expire(res["offer_id"]))
        status = await live.app.state.pool.fetchval("SELECT status FROM offers WHERE id=$1", res["offer_id"])
        assert (status == "ACCEPTED") == (acc.status_code == 200)
        assert (status == "EXPIRED") == (exp["result"] == "expired")
        rid = await live.app.state.pool.fetchval("SELECT rider_id FROM orders WHERE id=$1", o["id"])
        assert (rid is not None) == (status == "ACCEPTED")
        await live.app.state.pool.execute("UPDATE orders SET status='DELIVERED' WHERE id=$1", o["id"])  # free capacity


async def test_rider_never_exceeds_capacity_under_parallel_dispatch(live):
    a, d = await setup(live, riders=1, capacity=2)
    lat, lng = await resto_pos(live, a)
    rider = a["riders"][0]
    await place(live, a, rider, lat, lng)
    orders = [await make_ready_order(live, a) for _ in range(8)]
    await asyncio.gather(*[d.dispatch(o["id"]) for o in orders])
    pending = await live.app.state.pool.fetch("SELECT id FROM offers WHERE status='PENDING' AND rider_id=$1", rider["id"])
    assert len(pending) == 2
    await asyncio.gather(*[live.post(f"/api/riders/{rider['id']}/offers/{p['id']}/accept", headers=auth(rider)) for p in pending])
    await asyncio.gather(*[d.dispatch(o["id"]) for o in orders])
    assert await live.app.state.pool.fetchval("SELECT count(*) FROM offers WHERE status='PENDING'") == 0
    assert await live.app.state.pool.fetchval("SELECT count(*) FROM orders WHERE rider_id=$1", rider["id"]) == 2


async def test_cancel_with_live_offer_cancels_offer(live):
    a, d = await setup(live, riders=1)
    lat, lng = await resto_pos(live, a)
    rider = a["riders"][0]
    await place(live, a, rider, lat, lng)
    o = await make_ready_order(live, a)
    res = await d.dispatch(o["id"])
    c = await live.post(f"/api/orders/{o['id']}/status", json={"status": "CANCELLED"}, headers=auth(a["restaurants"][0]))
    assert c.status_code == 200
    late = await live.post(f"/api/riders/{rider['id']}/offers/{res['offer_id']}/accept", headers=auth(rider))
    assert late.status_code == 409 and late.json()["error"]["code"] == "OFFER_CANCELLED"


async def test_decline_moves_to_next_rider_immediately(live):
    a, d = await setup(live, riders=2)
    lat, lng = await resto_pos(live, a)
    r0, r1 = a["riders"]
    await place(live, a, r0, lat + 0.001, lng)
    await place(live, a, r1, lat + 0.01, lng)
    o = await make_ready_order(live, a)
    first = await d.dispatch(o["id"])
    assert (await live.post(f"/api/riders/{r0['id']}/offers/{first['offer_id']}/decline", headers=auth(r0))).status_code == 200
    assert (await d.dispatch(o["id"]))["rider_id"] == r1["id"]


async def test_offline_rider_gets_no_offers(live):
    a, d = await setup(live, riders=1)
    lat, lng = await resto_pos(live, a)
    await live.app.state.ping.record(a["riders"][0]["id"], lat, lng, now=1_000, ts_ms=1_000)   # pinged ages ago
    o = await make_ready_order(live, a)
    assert (await d.dispatch(o["id"]))["result"] == "no_candidates"


async def test_stress_no_double_assignment_and_capacity_respected(live):
    """Mini version of the evaluator's simulator: 20 riders (cap 2), 60 orders, concurrent dispatch + accept."""
    a, d = await setup(live, riders=20, restaurants=3, customers=10, capacity=2)
    lat, lng = await resto_pos(live, a)
    for i, rider in enumerate(a["riders"]):
        await place(live, a, rider, lat + 0.002 * (i % 7), lng + 0.002 * (i // 7))
    orders = await asyncio.gather(*[make_ready_order(live, a, customer_idx=i % 10, restaurant_idx=0) for i in range(60)])
    by_id = {r["id"]: r for r in a["riders"]}

    async def rider_loop(rider):
        for _ in range(40):
            offers = (await live.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider))).json()["offers"]
            for off in offers:
                await live.post(f"/api/riders/{rider['id']}/offers/{off['offer_id']}/accept", headers=auth(rider))
            await asyncio.sleep(0.01)

    async def dispatch_loop():
        for _ in range(40):
            await asyncio.gather(*[d.dispatch(o["id"]) for o in orders])
            await asyncio.sleep(0.01)

    await asyncio.gather(dispatch_loop(), *[rider_loop(r) for r in by_id.values()])
    pool = live.app.state.pool
    # liveness: loops above stop at a fixed count, so let the system settle (offers still pending get accepted)
    for _ in range(30):
        if await pool.fetchval("SELECT count(*) FROM orders WHERE rider_id IS NOT NULL") == 40:
            break
        await asyncio.gather(*[d.dispatch(o["id"]) for o in orders])
        for rider in by_id.values():
            for off in (await live.get(f"/api/riders/{rider['id']}/offers", headers=auth(rider))).json()["offers"]:
                await live.post(f"/api/riders/{rider['id']}/offers/{off['offer_id']}/accept", headers=auth(rider))
    assert await pool.fetchval("SELECT count(*) FROM (SELECT order_id FROM offers WHERE status='ACCEPTED' GROUP BY 1 HAVING count(*)>1) x") == 0
    assert await pool.fetchval("SELECT max(c) FROM (SELECT count(*) c FROM orders WHERE rider_id IS NOT NULL GROUP BY rider_id) x") <= 2
    assigned = await pool.fetchval("SELECT count(*) FROM orders WHERE rider_id IS NOT NULL")
    assert assigned == 40   # 20 riders x capacity 2, nothing delivered yet
