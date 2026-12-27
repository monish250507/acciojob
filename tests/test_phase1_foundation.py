import jwt

from app.geo import haversine_km
from app.security import create_token, decode_token, hash_password, verify_password


def test_docs_and_openapi_served(client):
    assert client.get("/docs").status_code == 200
    spec = client.get("/openapi.json").json()
    assert "/api/auth/register" in spec["paths"]


def test_missing_token_uses_standard_error_format(client):
    r = client.get("/api/auth/me")
    assert r.status_code == 401
    err = r.json()["error"]
    assert err["code"] == "UNAUTHORIZED" and err["request_id"] and "details" in err


def test_bad_token_rejected(client):
    r = client.get("/api/auth/me", headers={"Authorization": "Bearer nope"})
    assert r.status_code == 401 and r.json()["error"]["code"] == "INVALID_TOKEN"


def test_valid_token_roundtrip(client):
    t = create_token("abc", "rider")
    r = client.get("/api/auth/me", headers={"Authorization": f"Bearer {t}"})
    assert r.json() == {"id": "abc", "role": "rider"}


def test_token_with_unknown_role_rejected():
    bad = jwt.encode({"sub": "x", "role": "root"}, "test-secret-test-secret-test-secret-123", algorithm="HS256")
    try:
        decode_token(bad)
        assert False
    except Exception as e:
        assert getattr(e, "code", "") == "INVALID_TOKEN"


def test_validation_error_format(client):
    r = client.post("/api/auth/register", json={"role": "wizard"})
    assert r.status_code == 422
    assert r.json()["error"]["code"] == "VALIDATION_ERROR"


def test_unknown_route_uses_standard_error(client):
    r = client.get("/nope")
    assert r.status_code == 404 and r.json()["error"]["code"] == "NOT_FOUND"


def test_password_hashing():
    h = hash_password("correct horse")
    assert verify_password("correct horse", h) and not verify_password("wrong", h)


def test_haversine_known_distance():
    # Mumbai CST -> Bandra is roughly 10-11 km
    d = haversine_km(18.9398, 72.8355, 19.0596, 72.8295)
    assert 12 < d < 14.5
