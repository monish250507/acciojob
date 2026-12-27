from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.responses import ORJSONResponse

from .config import get_settings
from .errors import install_error_handlers


def create_app(init_resources: bool = True) -> FastAPI:
    settings = get_settings()

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if init_resources:
            from .db import create_pool, init_schema
            from .redis_client import create_redis
            app.state.pool = await create_pool(settings.database_url)
            await init_schema(app.state.pool)
            app.state.redis = create_redis(settings.redis_url)
            from .modules.locations import Ping
            app.state.ping = Ping(app.state.redis)
            from arq import create_pool as create_arq_pool
            from arq.connections import RedisSettings
            from .modules.dispatch import Dispatcher
            app.state.queue = await create_arq_pool(RedisSettings.from_dsn(settings.redis_url))
            app.state.dispatcher = Dispatcher(app.state.pool, app.state.redis, app.state.queue)
            app.state.loc_buffer = []
            from .modules import tracking
            app.state.hub = tracking.Hub(app.state.redis)
            await app.state.hub.start()

            async def _on_loc(rider_id, lat, lng, res):
                await tracking.on_location(app, rider_id, lat, lng, res)
            app.state.on_location = _on_loc
            import asyncio
            from .modules.history import run_flusher
            app.state.flusher = asyncio.create_task(run_flusher(app))
            app.state.inline_worker = None
            if settings.inline_worker:
                from arq.worker import create_worker
                from .worker import WorkerSettings
                app.state.inline_worker = create_worker(WorkerSettings, handle_signals=False)
                app.state.inline_worker_task = asyncio.create_task(app.state.inline_worker.async_run())
        yield
        if init_resources:
            if app.state.inline_worker is not None:
                app.state.inline_worker_task.cancel()
                await app.state.inline_worker.close()
            app.state.flusher.cancel()
            await app.state.hub.stop()
            await app.state.queue.aclose()
            await app.state.pool.close()
            await app.state.redis.aclose()

    app = FastAPI(
        title="Tomato Live API",
        version="1.0.0",
        description="Order dispatch and live tracking backend. Auth: Bearer JWT. Errors: {error:{code,message,details,request_id}}.",
        default_response_class=ORJSONResponse,
        lifespan=lifespan,
        docs_url="/docs",
        openapi_url="/openapi.json",
    )
    from .ratelimit import install_rate_limit
    install_rate_limit(app)      # added first so request-id middleware (added next) wraps it
    install_error_handlers(app)

    @app.get("/health", tags=["meta"])
    async def health():
        return {"status": "ok"}

    from .modules import auth, dispatch, locations, orders, payments, support, tracking
    app.include_router(auth.router)
    app.include_router(orders.router)
    app.include_router(payments.router)
    app.include_router(locations.router)
    app.include_router(dispatch.router)
    app.include_router(tracking.router)
    app.include_router(support.router)
    if settings.eval_enabled:
        from .modules import eval_hooks
        app.include_router(eval_hooks.router)
    return app


app = create_app() if __name__ != "__main__" else None
