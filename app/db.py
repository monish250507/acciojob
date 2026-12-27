import json
from contextlib import asynccontextmanager
from pathlib import Path

import asyncpg
from fastapi import Request


async def _init_conn(conn: asyncpg.Connection) -> None:
    await conn.set_type_codec("jsonb", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")
    await conn.set_type_codec("json", encoder=json.dumps, decoder=json.loads, schema="pg_catalog")


async def create_pool(dsn: str) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn, min_size=2, max_size=20, init=_init_conn)


async def init_schema(pool: asyncpg.Pool) -> None:
    sql = (Path(__file__).parent / "schema.sql").read_text()
    async with pool.acquire() as c:
        # advisory lock so api + worker starting together do not race on DDL
        await c.execute("SELECT pg_advisory_lock(727201)")
        try:
            await c.execute(sql)
        finally:
            await c.execute("SELECT pg_advisory_unlock(727201)")


def pool_of(request: Request) -> asyncpg.Pool:
    return request.app.state.pool


@asynccontextmanager
async def tx(pool: asyncpg.Pool):
    async with pool.acquire() as conn:
        async with conn.transaction():
            yield conn
