import fakeredis.aioredis as fr
import pytest

from app.modules import locations as L

T0 = 1_700_000_000_000


@pytest.fixture
async def redis():
    r = fr.FakeRedis(decode_responses=True)
    yield r
    await r.flushall()


async def ping(redis, rid, lat, lng, ts, now=None):
    return await L.Ping(redis).record(rid, lat, lng, ts_ms=ts, now=now or ts)


async def test_first_ping_online_and_nearest_first(redis):
    await ping(redis, "far", 19.10, 72.87, T0)
    await ping(redis, "near", 19.071, 72.871, T0)
    res = await L.nearby(redis, 19.07, 72.87, 10, now=T0 + 1000)
    assert [r[0] for r in res] == ["near", "far"]
    assert res[0][1] < res[1][1]


async def test_radius_filters(redis):
    await ping(redis, "a", 19.07, 72.87, T0)
    await ping(redis, "b", 19.30, 72.87, T0)  # ~25 km
    assert [r[0] for r in await L.nearby(redis, 19.07, 72.87, 5, now=T0)] == ["a"]


async def test_stale_and_duplicate_pings_ignored(redis):
    assert (await ping(redis, "r", 19.0, 72.0, T0 + 5000))["accepted"]
    assert not (await ping(redis, "r", 19.5, 72.5, T0 + 5000, now=T0 + 6000))["accepted"]   # duplicate ts
    assert not (await ping(redis, "r", 19.5, 72.5, T0, now=T0 + 6000))["accepted"]          # out of order
    pos = await L.last_position(redis, "r")
    assert pos["lat"] == 19.0


async def test_silent_rider_goes_offline_after_60s(redis):
    await ping(redis, "r", 19.07, 72.87, T0)
    assert await L.is_online(redis, "r", now=T0 + 59_000)
    assert not await L.is_online(redis, "r", now=T0 + 61_000)
    assert await L.nearby(redis, 19.07, 72.87, 5, now=T0 + 61_000) == []   # excluded even before the sweeper runs
    assert await L.sweep_offline(redis, now=T0 + 61_000) == ["r"]
    assert await redis.zcard(L.GEO) == 0 and await redis.zcard(L.SEEN) == 0
    assert await L.last_position(redis, "r")  # last known position is kept for tracking


async def test_rider_comes_back_online_with_next_ping(redis):
    await ping(redis, "r", 19.07, 72.87, T0)
    await L.sweep_offline(redis, now=T0 + 90_000)
    await ping(redis, "r", 19.0701, 72.8701, T0 + 95_000)
    assert [r[0] for r in await L.nearby(redis, 19.07, 72.87, 5, now=T0 + 96_000)] == ["r"]


async def test_teleport_is_suspect_and_hidden_from_dispatch_then_recovers(redis):
    await ping(redis, "r", 19.07, 72.87, T0)
    r1 = await ping(redis, "r", 28.6, 77.2, T0 + 5000)       # Delhi 5s later
    assert r1["accepted"] and r1["suspect"]
    assert await L.nearby(redis, 19.07, 72.87, 5000, now=T0 + 5000) == []
    r2 = await ping(redis, "r", 19.0705, 72.8705, T0 + 10_000)  # back to a sane spot
    assert not r2["suspect"]
    assert [x[0] for x in await L.nearby(redis, 19.07, 72.87, 5, now=T0 + 10_000)] == ["r"]


async def test_genuine_jump_accepted_after_three_strikes(redis):
    await ping(redis, "r", 19.07, 72.87, T0)
    flags = [(await ping(redis, "r", 28.6, 77.2 + i * 1e-5, T0 + 5000 * (i + 1)))["suspect"] for i in range(3)]
    assert flags == [True, True, False]


async def test_history_sampling(redis):
    a = await ping(redis, "r", 19.07, 72.87, T0)
    b = await ping(redis, "r", 19.07001, 72.87001, T0 + 5000)
    c = await ping(redis, "r", 19.07002, 72.87002, T0 + 16_000)
    assert a["sample"] and not b["sample"] and c["sample"]


async def test_concurrent_pings_never_corrupt(redis):
    import asyncio
    p = L.Ping(redis)
    await asyncio.gather(*[p.record("r", 19.07 + i * 1e-6, 72.87, ts_ms=T0 + i, now=T0 + i) for i in range(50)])
    assert (await L.last_position(redis, "r"))["lat"] > 19.07
    assert await redis.zcard(L.GEO) == 1


def test_ping_validation_and_ownership_http(client):
    from app.security import create_token
    h = {"Authorization": f"Bearer {create_token('rid_1', 'rider')}"}
    assert client.post("/api/riders/rid_1/location", json={"lat": 200, "lng": 0}, headers=h).status_code == 422
    assert client.post("/api/riders/rid_2/location", json={"lat": 1, "lng": 1}, headers=h).status_code == 403
    c = {"Authorization": f"Bearer {create_token('c1', 'customer')}"}
    assert client.post("/api/riders/rid_1/location", json={"lat": 1, "lng": 1}, headers=c).status_code == 403
