import hmac

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, EmailStr, Field

from ..config import get_settings
from ..db import pool_of, tx
from ..errors import AppError, conflict, forbidden, unauthorized
from ..geo import new_id
from ..security import Principal, create_token, current_principal, hash_password, verify_password

router = APIRouter(prefix="/api/auth", tags=["auth"])


class RegisterIn(BaseModel):
    role: str = Field(pattern="^(customer|restaurant|rider|admin)$")
    name: str = Field(min_length=1, max_length=100)
    email: str = Field(pattern=r"^[^@\s]+@[^@\s]+\.[^@\s]+$", max_length=200)
    password: str = Field(min_length=8, max_length=200)
    lat: float | None = Field(default=None, ge=-90, le=90)
    lng: float | None = Field(default=None, ge=-180, le=180)
    capacity: int = Field(default=2, ge=1, le=10)
    admin_code: str | None = None


class LoginIn(BaseModel):
    email: str
    password: str


@router.post("/register", status_code=201, summary="Create an account and get a JWT")
async def register(body: RegisterIn, request: Request):
    s = get_settings()
    if body.role == "admin":
        if not s.admin_signup_code or not body.admin_code or not hmac.compare_digest(body.admin_code, s.admin_signup_code):
            raise forbidden("Invalid admin signup code")
    if body.role in ("restaurant", "customer") and (body.lat is None or body.lng is None):
        raise AppError(422, "VALIDATION_ERROR", "lat and lng are required for restaurants and customers")
    uid = new_id(body.role[:3])
    pool = pool_of(request)
    try:
        async with tx(pool) as c:
            await c.execute(
                "INSERT INTO users(id, role, name, email, password_hash, lat, lng) VALUES($1,$2,$3,$4,$5,$6,$7)",
                uid, body.role, body.name, body.email.lower(), hash_password(body.password), body.lat, body.lng)
            if body.role == "rider":
                await c.execute("INSERT INTO riders(id, capacity) VALUES($1,$2)", uid, body.capacity)
    except Exception as e:  # unique violation on email
        if "users_email_key" in str(e):
            raise conflict("EMAIL_TAKEN", "Email already registered")
        raise
    return {"id": uid, "role": body.role, "token": create_token(uid, body.role)}


@router.post("/login", summary="Exchange email and password for a JWT")
async def login(body: LoginIn, request: Request):
    row = await pool_of(request).fetchrow("SELECT id, role, password_hash FROM users WHERE email=$1", body.email.lower())
    if not row or not row["password_hash"] or not verify_password(body.password, row["password_hash"]):
        raise unauthorized("Invalid email or password", "INVALID_CREDENTIALS")
    return {"id": row["id"], "role": row["role"], "token": create_token(row["id"], row["role"])}


@router.get("/me", summary="Who am I")
async def me(p: Principal = Depends(current_principal)):
    return {"id": p.id, "role": p.role}
