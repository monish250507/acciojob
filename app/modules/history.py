"""Sampled location history, written in batches so pings never wait on Postgres."""
import asyncio
from datetime import datetime, timezone


async def flush_once(app) -> int:
    buf = app.state.loc_buffer
    if not buf:
        return 0
    batch, buf[:] = buf[:], []
    rows = [(r, lat, lng, datetime.fromtimestamp(ts / 1000, tz=timezone.utc)) for r, lat, lng, ts in batch]
    try:
        await app.state.pool.executemany("INSERT INTO rider_location_history(rider_id, lat, lng, at) VALUES($1,$2,$3,$4)", rows)
    except Exception:
        buf[:0] = batch[:5000]  # keep (bounded) and retry next tick
        return 0
    return len(rows)


async def run_flusher(app, interval: float = 5.0):
    while True:
        await asyncio.sleep(interval)
        await flush_once(app)
