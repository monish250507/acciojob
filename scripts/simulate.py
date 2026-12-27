"""Load simulator: N moving riders + M orders against a running deployment, then invariant checks.

  python scripts/simulate.py --base http://localhost:8000 --riders 100 --orders 300 --window 120
Needs EVAL_ENABLED=true on the target and the webhook secret (default whsec_aiopen_r2_test).
"""
import argparse
import asyncio
import json
import random
import statistics
import time
import hmac
import hashlib
import uuid

import httpx

NEAR = {"lat": 19.0760, "lng": 72.8777}


def sign(secret, raw):
    t = int(time.time())
    return f"t={t},v1=" + hmac.new(secret.encode(), f"{t}.".encode() + raw, hashlib.sha256).hexdigest()


def H(a):
    return {"Authorization": f"Bearer {a['token']}"}


async def main(a):
    limits = httpx.Limits(max_connections=400)
    async with httpx.AsyncClient(base_url=a.base, timeout=30, limits=limits) as c:
        r = await c.post("/api/eval/actors", json={"riders": a.riders, "restaurants": 10, "customers": 60, "near": NEAR, "rider_capacity": 2})
        r.raise_for_status()
        actors = r.json()
        riders, restos, custs = actors["riders"], actors["restaurants"], actors["customers"]
        stop = asyncio.Event()
        accepted: dict[str, str] = {}          # order_id -> rider_id (client-side truth)
        dup_accepts, over_cap, errors = [], [], []
        holding: dict[str, int] = {r_["id"]: 0 for r_ in riders}
        ready_at: dict[str, float] = {}
        assigned_lat: list[float] = []
        delivered = set()

        async def rider(rd):
            lat, lng = NEAR["lat"] + random.uniform(-.02, .02), NEAR["lng"] + random.uniform(-.02, .02)
            last_ping = 0.0
            while not stop.is_set():
                now = time.time()
                if now - last_ping >= 5:
                    lat += random.uniform(-.0008, .0008); lng += random.uniform(-.0008, .0008)
                    await c.post(f"/api/riders/{rd['id']}/location", json={"lat": lat, "lng": lng}, headers=H(rd))
                    last_ping = now
                resp = await c.get(f"/api/riders/{rd['id']}/offers", headers=H(rd))
                if resp.status_code == 200:
                    for off in resp.json()["offers"]:
                        ar = await c.post(f"/api/riders/{rd['id']}/offers/{off['offer_id']}/accept", headers=H(rd))
                        if ar.status_code == 200 and not ar.json().get("replay"):
                            oid = off["order_id"]
                            if oid in accepted and accepted[oid] != rd["id"]:
                                dup_accepts.append(oid)
                            accepted[oid] = rd["id"]
                            holding[rd["id"]] += 1
                            if holding[rd["id"]] > rd["capacity"]:
                                over_cap.append(rd["id"])
                            if oid in ready_at:
                                assigned_lat.append(time.time() - ready_at[oid])
                            asyncio.create_task(deliver(rd, oid))
                        elif ar.status_code not in (200, 409):
                            errors.append(("accept", ar.status_code))
                await asyncio.sleep(1.0)

        async def deliver(rd, oid):
            await asyncio.sleep(random.uniform(8, 16))                      # ride to restaurant
            r1 = await c.post(f"/api/orders/{oid}/status", json={"status": "PICKED_UP"}, headers=H(rd))
            await asyncio.sleep(random.uniform(8, 16))                      # ride to customer
            r2 = await c.post(f"/api/orders/{oid}/status", json={"status": "DELIVERED"}, headers=H(rd))
            holding[rd["id"]] -= 1
            if r1.status_code == 200 and r2.status_code == 200:
                delivered.add(oid)
            else:
                errors.append(("deliver", r1.status_code, r2.status_code))

        async def place(i):
            await asyncio.sleep(random.uniform(0, a.window))
            cu, re = random.choice(custs), random.choice(restos)
            r1 = await c.post("/api/orders", json={"restaurant_id": re["id"], "items": [{"name": "meal", "price": 100}]},
                              headers={**H(cu), "Idempotency-Key": uuid.uuid4().hex})
            if r1.status_code != 201:
                errors.append(("create", r1.status_code, r1.text[:100])); return
            oid = r1.json()["id"]
            raw = json.dumps({"id": "evt_" + oid, "type": "payment.succeeded", "data": {"order_id": oid, "amount": 100}}).encode()
            r2 = await c.post("/api/payments/webhook", content=raw, headers={"X-Signature": sign(a.secret, raw)})
            await asyncio.sleep(random.uniform(1, 4))                       # kitchen
            ready_at[oid] = time.time()
            r3 = await c.post(f"/api/orders/{oid}/status", json={"status": "READY"}, headers=H(re))
            if r2.status_code != 200 or r3.status_code != 200:
                errors.append(("pay/ready", r2.status_code, r3.status_code))

        tasks = [asyncio.create_task(rider(r_)) for r_ in riders]
        t0 = time.time()
        await asyncio.gather(*[place(i) for i in range(a.orders)])
        print(f"all {a.orders} orders placed in {time.time()-t0:.0f}s; draining...")
        deadline = time.time() + a.drain
        while time.time() < deadline and len(delivered) < a.orders:
            await asyncio.sleep(2)
        stop.set()
        await asyncio.gather(*tasks, return_exceptions=True)

        print("\n=== RESULT ===")
        print(f"orders: {a.orders}  assigned: {len(accepted)}  delivered: {len(delivered)}")
        print(f"double assignments: {len(dup_accepts)}   capacity violations: {len(over_cap)}   errors: {len(errors)} {errors[:3]}")
        if assigned_lat:
            q = statistics.quantiles(assigned_lat, n=20)
            print(f"time READY -> accepted  p50={statistics.median(assigned_lat):.1f}s  p95={q[18]:.1f}s")
        ok = not dup_accepts and not over_cap
        print("INVARIANTS:", "PASS" if ok else "FAIL")
        raise SystemExit(0 if ok else 1)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--base", default="http://localhost:8000")
    ap.add_argument("--riders", type=int, default=100)
    ap.add_argument("--orders", type=int, default=200)
    ap.add_argument("--window", type=int, default=60, help="seconds over which orders arrive")
    ap.add_argument("--drain", type=int, default=240)
    ap.add_argument("--secret", default="whsec_aiopen_r2_test")
    asyncio.run(main(ap.parse_args()))
