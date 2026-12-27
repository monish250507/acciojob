import hashlib
import hmac
import os
import time
from dataclasses import dataclass

import jwt
from fastapi import Depends, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer

from .config import get_settings
from .errors import forbidden, unauthorized

ROLES = ("customer", "restaurant", "rider", "admin")
_bearer = HTTPBearer(auto_error=False, description="JWT from /api/auth/login or /api/eval/actors")


@dataclass(frozen=True)
class Principal:
    id: str
    role: str


def create_token(actor_id: str, role: str) -> str:
    s = get_settings()
    now = int(time.time())
    return jwt.encode({"sub": actor_id, "role": role, "iat": now, "exp": now + s.jwt_ttl_seconds}, s.jwt_secret, algorithm="HS256")


def decode_token(token: str) -> Principal:
    try:
        data = jwt.decode(token, get_settings().jwt_secret, algorithms=["HS256"])
    except jwt.ExpiredSignatureError:
        raise unauthorized("Token expired", "TOKEN_EXPIRED")
    except jwt.PyJWTError:
        raise unauthorized("Invalid token", "INVALID_TOKEN")
    if data.get("role") not in ROLES or not data.get("sub"):
        raise unauthorized("Invalid token", "INVALID_TOKEN")
    return Principal(id=data["sub"], role=data["role"])


async def current_principal(request: Request, creds: HTTPAuthorizationCredentials | None = Depends(_bearer)) -> Principal:
    if creds is None:
        raise unauthorized()
    p = decode_token(creds.credentials)
    request.state.principal = p
    return p


def require_roles(*roles: str):
    async def dep(p: Principal = Depends(current_principal)) -> Principal:
        if p.role not in roles:
            raise forbidden(f"Requires role: {', '.join(roles)}")
        return p
    return dep


def hash_password(password: str, salt: bytes | None = None) -> str:
    salt = salt or os.urandom(16)
    dk = hashlib.scrypt(password.encode(), salt=salt, n=2**14, r=8, p=1)
    return salt.hex() + "$" + dk.hex()


def verify_password(password: str, stored: str) -> bool:
    try:
        salt_hex, dk_hex = stored.split("$")
        dk = hashlib.scrypt(password.encode(), salt=bytes.fromhex(salt_hex), n=2**14, r=8, p=1)
        return hmac.compare_digest(dk.hex(), dk_hex)
    except Exception:
        return False
