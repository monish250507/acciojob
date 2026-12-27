"""Rider location ingestion on Redis.

Keys
  riders:geo      GEO set   - riders who are online AND whose last position is trustworthy (dispatch reads this)
  riders:seen     ZSET      - rider_id -> server time (ms) of last accepted ping (offline detection)
  rider:{id}      HASH      - lat,lng,cts,sts,suspect,tlat,tlng,tts,strikes,hts
One Lua script does stale-check + teleport-check + all writes atomically, so readers never see a half update.
"""
import time

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

from ..config import get_settings
from ..errors import forbidden
from ..security import Principal, require_roles

GEO, SEEN = "riders:geo", "riders:seen"
HIST_MIN_MS, HIST_MIN_M = 15000, 50

PING_LUA = """
local geo, seen, h = KEYS[1], KEYS[2], KEYS[3]
local id, lat, lng, cts, now, maxkmh = ARGV[1], tonumber(ARGV[2]), tonumber(ARGV[3]), tonumber(ARGV[4]), tonumber(ARGV[5]), tonumber(ARGV[6])
local prev = redis.call('HMGET', h, 'cts', 'tlat', 'tlng', 'tts', 'strikes', 'hts', 'lat', 'lng', 'sts')
local pcts = tonumber(prev[1])
if pcts and cts <= pcts then
  return {0, 0, 0, 0}
end
local function hav(a1, o1, a2, o2)
  local r = math.rad
  local dphi, dl = r(a2 - a1), r(o2 - o1)
  local x = math.sin(dphi / 2) ^ 2 + math.cos(r(a1)) * math.cos(r(a2)) * math.sin(dl / 2) ^ 2
  return 2 * 6371.0088 * math.asin(math.min(1, math.sqrt(x)))
end
local suspect, speed, strikes = 0, 0, tonumber(prev[5]) or 0
local tlat, tlng, tts = tonumber(prev[2]), tonumber(prev[3]), tonumber(prev[4])
if tlat then
  local dt = (cts - tts) / 3600000.0
  if dt < 1 / 3600.0 then dt = 1 / 3600.0 end  -- floor at 1s so near-simultaneous pings are not mistaken for teleports
  speed = hav(tlat, tlng, lat, lng) / dt
  if speed > maxkmh then
    strikes = strikes + 1
    if strikes >= 3 then strikes = 0 else suspect = 1 end
  else
    strikes = 0
  end
end
redis.call('HSET', h, 'lat', lat, 'lng', lng, 'cts', cts, 'sts', now, 'suspect', suspect, 'strikes', strikes, 'speed', speed)
if suspect == 0 then
  redis.call('HSET', h, 'tlat', lat, 'tlng', lng, 'tts', cts)
  redis.call('GEOADD', geo, lng, lat, id)
else
  redis.call('ZREM', geo, id)
end
redis.call('ZADD', seen, now, id)
local sample = 0
local hts, plat, plng = tonumber(prev[6]), tonumber(prev[7]), tonumber(prev[8])
if (not hts) or (now - hts >= %(hist_ms)d) or (plat and hav(plat, plng, lat, lng) * 1000 >= %(hist_m)d) then
  sample = 1
  redis.call('HSET', h, 'hts', now)
end
return {1, suspect, sample, math.floor(speed)}
""" % {"hist_ms": HIST_MIN_MS, "hist_m": HIST_MIN_M}


def now_ms() -> int:
    return int(time.time() * 1000)


class Ping:
    """Registers the script once per Redis client."""

    def __init__(self, redis):
        self.redis = redis
        self.script = redis.register_script(PING_LUA)

    async def record(self, rider_id: str, lat: float, lng: float, ts_ms: int | None = None, now: int | None = None):
        s = get_settings()
        now = now or now_ms()
        cts = min(ts_ms, now + 5000) if ts_ms else now
        res = await self.script(keys=[GEO, SEEN, f"rider:{rider_id}"], args=[rider_id, lat, lng, cts, now, s.max_rider_speed_kmh])
        accepted, suspect, sample, speed = (int(x) for x in res)
        return {"accepted": bool(accepted), "suspect": bool(suspect), "sample": bool(sample), "speed_kmh": speed, "cts": cts}


async def nearby(redis, lat: float, lng: float, radius_km: float, count: int = 60, now: int | None = None) -> list[tuple[str, float]]:
    """Online, trusted riders within radius, nearest first: [(rider_id, km)]."""
    now = now or now_ms()
    cutoff = now - get_settings().rider_offline_seconds * 1000
    found = await redis.geosearch(GEO, longitude=lng, latitude=lat, radius=radius_km, unit="km", sort="ASC", count=count, withdist=True)
    if not found:
        return []
    ids = [f[0] for f in found]
    seen = await redis.zmscore(SEEN, ids)
    return [(f[0], float(f[1])) for f, sc in zip(found, seen) if sc is not None and sc >= cutoff]


async def sweep_offline(redis, now: int | None = None) -> list[str]:
    """Drop riders silent for > rider_offline_seconds from geo + seen. Returns who went offline."""
    now = now or now_ms()
    cutoff = now - get_settings().rider_offline_seconds * 1000
    stale = await redis.zrangebyscore(SEEN, "-inf", f"({cutoff}")
    if stale:
        async with redis.pipeline(transaction=True) as p:
            p.zrem(SEEN, *stale)
            p.zrem(GEO, *stale)
            await p.execute()
    return stale


async def is_online(redis, rider_id: str, now: int | None = None) -> bool:
    sc = await redis.zscore(SEEN, rider_id)
    return sc is not None and sc >= (now or now_ms()) - get_settings().rider_offline_seconds * 1000


async def last_position(redis, rider_id: str) -> dict | None:
    h = await redis.hgetall(f"rider:{rider_id}")
    if not h or "lat" not in h:
        return None
    return {"lat": float(h["lat"]), "lng": float(h["lng"]), "ts": int(float(h.get("sts", 0))), "suspect": h.get("suspect") == "1"}


# ------------------------------------------------------------------ HTTP
router = APIRouter(prefix="/api/riders", tags=["riders"])


class LocationIn(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)
    ts: int | None = Field(default=None, description="Client epoch milliseconds (optional). Older/duplicate pings are ignored.")
    accuracy: float | None = Field(default=None, ge=0)
    heading: float | None = None
    speed: float | None = None


@router.post("/{rider_id}/location", summary="Rider location ping (every ~5s)")
async def post_location(rider_id: str, body: LocationIn, request: Request, p: Principal = Depends(require_roles("rider", "admin"))):
    if p.role == "rider" and p.id != rider_id:
        raise forbidden("A rider can only report their own location")
    ping: Ping = request.app.state.ping
    res = await ping.record(rider_id, body.lat, body.lng, body.ts)
    if res["accepted"]:
        hook = getattr(request.app.state, "on_location", None)
        if hook is not None:
            await hook(rider_id, body.lat, body.lng, res)
        if res["sample"]:
            buf = getattr(request.app.state, "loc_buffer", None)
            if buf is not None:
                buf.append((rider_id, body.lat, body.lng, res["cts"]))
    return {"status": "ok" if res["accepted"] and not res["suspect"] else ("suspect" if res["accepted"] else "stale"),
            "accepted": res["accepted"]}


@router.get("/{rider_id}/status", summary="Rider online state and last position")
async def rider_status(rider_id: str, request: Request, p: Principal = Depends(require_roles("rider", "admin"))):
    if p.role == "rider" and p.id != rider_id:
        raise forbidden()
    r = request.app.state.redis
    return {"rider_id": rider_id, "online": await is_online(r, rider_id), "position": await last_position(r, rider_id)}
