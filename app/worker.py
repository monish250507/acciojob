"""arq worker process:  arq app.worker.WorkerSettings"""
from arq import cron
from arq.connections import RedisSettings

from .config import get_settings
from .db import create_pool, init_schema
from .events import republish_unpublished
from .modules import locations
from .modules.dispatch import Dispatcher
from .redis_client import create_redis


async def startup(ctx):
    s = get_settings()
    ctx["pool"] = await create_pool(s.database_url)
    await init_schema(ctx["pool"])
    ctx["rds"] = create_redis(s.redis_url)          # our own client; ctx["redis"] is arq's queue connection
    ctx["dispatcher"] = Dispatcher(ctx["pool"], ctx["rds"], ctx["redis"])


async def shutdown(ctx):
    await ctx["pool"].close()
    await ctx["rds"].aclose()


async def dispatch_order(ctx, order_id: str):
    return await ctx["dispatcher"].dispatch(order_id)


async def expire_offer(ctx, offer_id: str):
    return await ctx["dispatcher"].expire(offer_id)


async def sweep(ctx):
    """Every 5 s: repair anything the queue lost, and take silent riders offline."""
    d = ctx["dispatcher"]
    await locations.sweep_offline(ctx["rds"])
    await d.expire_overdue()
    await d.recover_stalled()
    await republish_unpublished(ctx["pool"], ctx["rds"])


class WorkerSettings:
    functions = [dispatch_order, expire_offer]
    cron_jobs = [cron(sweep, second={0, 5, 10, 15, 20, 25, 30, 35, 40, 45, 50, 55}, run_at_startup=True, unique=True)]
    redis_settings = RedisSettings.from_dsn(get_settings().redis_url)
    on_startup = startup
    on_shutdown = shutdown
    keep_result = 0
    max_jobs = 50
    job_timeout = 30
