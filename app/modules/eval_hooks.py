"""Test hook used by the automated evaluator. Only mounted when EVAL_ENABLED=true."""
import math
import random

from fastapi import APIRouter, Request
from pydantic import BaseModel, Field

from ..db import pool_of, tx
from ..geo import new_id
from ..security import create_token

router = APIRouter(prefix="/api/eval", tags=["eval"])


class Near(BaseModel):
    lat: float = Field(ge=-90, le=90)
    lng: float = Field(ge=-180, le=180)


class ActorsIn(BaseModel):
    riders: int = Field(default=0, ge=0, le=2000)
    restaurants: int = Field(default=0, ge=0, le=2000)
    customers: int = Field(default=0, ge=0, le=5000)
    near: Near
    rider_capacity: int = Field(default=2, ge=1, le=10)


def _scatter(near: Near, radius_km: float) -> tuple[float, float]:
    r = radius_km * math.sqrt(random.random())
    th = random.random() * 2 * math.pi
    dlat = (r * math.cos(th)) / 111.0
    dlng = (r * math.sin(th)) / (111.0 * max(0.2, math.cos(math.radians(near.lat))))
    return near.lat + dlat, near.lng + dlng


@router.post("/actors", summary="Create riders, restaurants and customers with tokens (test hook)")
async def create_actors(body: ActorsIn, request: Request):
    users, riders, out = [], [], {"riders": [], "restaurants": [], "customers": []}
    for _ in range(body.riders):
        i = new_id("rid")
        users.append((i, "rider", f"Rider {i[-4:]}", None, None))
        riders.append((i, body.rider_capacity))
        out["riders"].append({"id": i, "token": create_token(i, "rider"), "capacity": body.rider_capacity})
    for kind, n, radius in (("restaurant", body.restaurants, 3.0), ("customer", body.customers, 4.0)):
        for _ in range(n):
            i = new_id(kind[:3])
            lat, lng = _scatter(body.near, radius)
            users.append((i, kind, f"{kind.title()} {i[-4:]}", lat, lng))
            out[kind + "s"].append({"id": i, "token": create_token(i, kind)})
    async with tx(pool_of(request)) as c:
        await c.executemany("INSERT INTO users(id, role, name, lat, lng) VALUES($1,$2,$3,$4,$5)", users)
        await c.executemany("INSERT INTO riders(id, capacity) VALUES($1,$2)", riders)
    return out
