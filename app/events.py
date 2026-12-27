"""Transactional outbox: events are written in the same DB transaction as the change,
then published to Redis after commit. A sweeper republishes anything left unpublished."""
import json

import asyncpg
import orjson


def channel(order_id: str) -> str:
    return f"order:{order_id}"


async def record(conn: asyncpg.Connection, order_id: str, type_: str, payload: dict) -> int:
    return await conn.fetchval(
        "INSERT INTO order_events(order_id, type, payload) VALUES($1,$2,$3::jsonb) RETURNING id",
        order_id, type_, json.loads(json.dumps(payload, default=str)))


async def flush(pool: asyncpg.Pool, redis, event_ids: list[int]) -> None:
    """Publish and mark published. Never raises: a failure leaves the rows for the sweeper."""
    if not event_ids:
        return
    try:
        rows = await pool.fetch("SELECT id, order_id, type, payload, at FROM order_events WHERE id = ANY($1::bigint[]) ORDER BY id", event_ids)
        for r in rows:
            msg = orjson.dumps({"id": r["id"], "type": r["type"], "order_id": r["order_id"], "data": r["payload"], "at": r["at"].isoformat()})
            await redis.publish(channel(r["order_id"]), msg)
        await pool.execute("UPDATE order_events SET published = true WHERE id = ANY($1::bigint[])", event_ids)
    except Exception:
        pass


async def republish_unpublished(pool: asyncpg.Pool, redis, older_than_seconds: float = 3.0) -> int:
    rows = await pool.fetch(
        "SELECT id FROM order_events WHERE NOT published AND at < now() - make_interval(secs => $1) ORDER BY id LIMIT 500",
        older_than_seconds)
    ids = [r["id"] for r in rows]
    await flush(pool, redis, ids)
    return len(ids)
