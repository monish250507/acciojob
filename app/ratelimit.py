"""Bonus: fixed-window rate limit per caller (token hash, else IP), kept in Redis so all workers share it.
Fails open if Redis is down. Webhook, health, docs and rider location pings are exempt."""
import hashlib
import time

from fastapi import FastAPI, Request
from fastapi.responses import ORJSONResponse

from .config import get_settings

EXEMPT_PREFIXES = ("/health", "/docs", "/openapi.json", "/api/payments/webhook", "/api/eval")


def _exempt(path: str) -> bool:
    return path.startswith(EXEMPT_PREFIXES) or path.endswith("/location")


def install_rate_limit(app: FastAPI) -> None:
    @app.middleware("http")
    async def limiter(request: Request, call_next):
        redis = getattr(request.app.state, "redis", None)
        limit = get_settings().rate_limit_per_minute
        if redis is None or limit <= 0 or _exempt(request.url.path):
            return await call_next(request)
        auth = request.headers.get("authorization")
        who = hashlib.sha1(auth.encode()).hexdigest()[:16] if auth else "ip:" + (request.client.host if request.client else "?")
        window = int(time.time() // 60)
        key = f"rl:{who}:{window}"
        try:
            n = await redis.incr(key)
            if n == 1:
                await redis.expire(key, 70)
        except Exception:
            return await call_next(request)
        if n > limit:
            retry = 60 - int(time.time() % 60)
            rid = getattr(request.state, "request_id", "-")
            return ORJSONResponse(
                {"error": {"code": "RATE_LIMITED", "message": "Too many requests", "details": {"limit_per_minute": limit}, "request_id": rid}},
                status_code=429, headers={"Retry-After": str(retry), "X-RateLimit-Limit": str(limit), "X-RateLimit-Remaining": "0"})
        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(max(0, limit - n))
        return response
