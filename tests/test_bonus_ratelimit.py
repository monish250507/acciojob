import fakeredis.aioredis as fr

from app.config import get_settings
from app.main import create_app
from app.security import create_token
from fastapi.testclient import TestClient


def test_rate_limit_returns_429_with_retry_after(monkeypatch):
    monkeypatch.setenv("RATE_LIMIT_PER_MINUTE", "5")
    get_settings.cache_clear()
    app = create_app(init_resources=False)
    app.state.redis = fr.FakeRedis(decode_responses=True)
    h = {"Authorization": f"Bearer {create_token('c1', 'customer')}"}
    with TestClient(app) as c:
        codes = [c.get("/api/auth/me", headers=h).status_code for _ in range(8)]
        r = c.get("/api/auth/me", headers=h)
        other = c.get("/api/auth/me", headers={"Authorization": f"Bearer {create_token('c2', 'customer')}"})
        health = c.get("/health")
    assert codes[:5] == [200] * 5 and set(codes[5:]) == {429}
    assert r.json()["error"]["code"] == "RATE_LIMITED" and int(r.headers["Retry-After"]) > 0
    assert other.status_code == 200 and health.status_code == 200   # per-caller buckets; health exempt
    get_settings.cache_clear()
