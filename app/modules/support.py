"""AI support: answers come from tool calls over real order data; the model never supplies a status.

  * `analyze_delay` is deterministic and is the single source of truth for "why is it late".
  * With ANTHROPIC_API_KEY the model phrases the answer, but only from tool results; the response also
    carries the facts (status, delay reason) read straight from the database, so they can be checked.
  * Without a key, or if the API fails, a template renders the same facts. The endpoint never invents anything.
"""
import json
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, Request
from pydantic import BaseModel, Field

from ..config import get_settings
from ..db import pool_of
from ..errors import AppError, forbidden, not_found
from ..security import Principal, current_principal, require_roles
from . import locations, tracking
from . import state_machine as sm

router = APIRouter(prefix="/api", tags=["support"])

REASONS = ("ON_TIME", "PAYMENT_DELAY", "RESTAURANT_PREP", "NO_RIDER_AVAILABLE", "RIDER_OFFLINE", "RIDER_TRAVEL", "OTHER")
# thresholds in seconds
PAYMENT_SLA, PREP_SLA, ASSIGN_SLA, PICKUP_SLA, TOTAL_SLA = 120, 20 * 60, 90, 10 * 60, 45 * 60


def _secs(a, b):
    return (b - a).total_seconds() if a and b else None


def analyze_delay(order: dict, offers: dict, rider_online: bool | None, eta_seconds: int | None, now: datetime) -> dict:
    """order: row dict; offers: {'expired':n,'declined':n,'pending':n}. Returns {is_late, reason, evidence}."""
    st = order["status"]
    if st in (sm.DELIVERED, sm.CANCELLED):
        return {"is_late": False, "reason": "ON_TIME" if st == sm.DELIVERED else "OTHER", "evidence": [f"order is {st}"]}
    age = _secs(order["created_at"], now)
    ev: list[str] = []
    if st == sm.PLACED:
        late = age > PAYMENT_SLA
        if late:
            ev.append(f"payment not confirmed {int(age)}s after the order was placed (payment_status={order['payment_status']})")
        return {"is_late": late, "reason": "PAYMENT_DELAY" if late else "ON_TIME", "evidence": ev or ["waiting for payment, still within normal time"]}
    if st == sm.ACCEPTED:
        waited = _secs(order["accepted_at"], now) or 0
        late = waited > PREP_SLA
        if late:
            ev.append(f"restaurant has had the order for {int(waited // 60)} min and has not marked it ready")
        return {"is_late": late, "reason": "RESTAURANT_PREP" if late else "ON_TIME", "evidence": ev or [f"being prepared for {int(waited)}s"]}
    if st == sm.READY and not order["rider_id"]:
        waited = _secs(order["ready_at"], now) or 0
        late = waited > ASSIGN_SLA
        if late:
            ev.append(f"ready for {int(waited)}s with no rider; {offers['expired']} offers lapsed, {offers['declined']} declined")
        return {"is_late": late, "reason": "NO_RIDER_AVAILABLE" if late else "ON_TIME", "evidence": ev or ["finding a rider"]}
    if st == sm.READY and order["rider_id"]:
        waited = _secs(order["ready_at"], now) or 0
        if rider_online is False:
            return {"is_late": True, "reason": "RIDER_OFFLINE", "evidence": ["assigned rider has not sent a location for over 60s"]}
        late = waited > PICKUP_SLA
        return {"is_late": late, "reason": "RIDER_TRAVEL" if late else "ON_TIME",
                "evidence": [f"rider assigned, waiting {int(waited)}s for pickup"] if late else ["rider is on the way to the restaurant"]}
    # PICKED_UP
    if rider_online is False:
        return {"is_late": True, "reason": "RIDER_OFFLINE", "evidence": ["rider has not sent a location for over 60s"]}
    late = age > TOTAL_SLA
    return {"is_late": late, "reason": "RIDER_TRAVEL" if late else "ON_TIME",
            "evidence": [f"order is {int(age // 60)} min old, estimated {eta_seconds}s to go"] if late else ["rider is on the way"]}


# ------------------------------------------------------------------ tools (all read-only, ownership enforced here)
class Tools:
    def __init__(self, app, principal: Principal):
        self.pool, self.redis, self.p = app.state.pool, app.state.redis, principal

    async def _order(self, order_id: str):
        r = await self.pool.fetchrow("SELECT * FROM orders WHERE id=$1", order_id)
        if r is None:
            return None
        if self.p.role != "admin" and r["customer_id"] != self.p.id:
            raise forbidden("You can only ask about your own orders")
        return r

    async def get_order(self, order_id: str) -> dict:
        r = await self._order(order_id)
        if r is None:
            return {"error": "order_not_found"}
        return {"order_id": r["id"], "status": r["status"], "payment_status": r["payment_status"], "total": float(r["total"]),
                "rider_assigned": bool(r["rider_id"]), "created_at": r["created_at"].isoformat()}

    async def get_timeline(self, order_id: str) -> dict:
        if await self._order(order_id) is None:
            return {"error": "order_not_found"}
        rows = await self.pool.fetch("SELECT type, payload, at FROM order_events WHERE order_id=$1 ORDER BY id", order_id)
        return {"events": [{"type": r["type"], "at": r["at"].isoformat(), "detail": r["payload"]} for r in rows]}

    async def get_rider_status(self, order_id: str) -> dict:
        r = await self._order(order_id)
        if r is None:
            return {"error": "order_not_found"}
        if not r["rider_id"]:
            return {"rider_assigned": False}
        pos = await locations.last_position(self.redis, r["rider_id"])
        online = await locations.is_online(self.redis, r["rider_id"])
        eta = await tracking.current_eta(self.redis, order_id)
        return {"rider_assigned": True, "online": online, "position": pos, "eta": eta}

    async def get_delay_analysis(self, order_id: str) -> dict:
        r = await self._order(order_id)
        if r is None:
            return {"error": "order_not_found"}
        return await self._analysis(r)

    async def _analysis(self, r) -> dict:
        rows = await self.pool.fetch("SELECT status, count(*) c FROM offers WHERE order_id=$1 GROUP BY status", r["id"])
        cnt = {x["status"]: x["c"] for x in rows}
        offers = {"expired": cnt.get("EXPIRED", 0), "declined": cnt.get("DECLINED", 0), "pending": cnt.get("PENDING", 0)}
        online = await locations.is_online(self.redis, r["rider_id"]) if r["rider_id"] else None
        eta = await tracking.current_eta(self.redis, r["id"])
        return analyze_delay(dict(r), offers, online, eta["seconds"] if eta else None, datetime.now(timezone.utc))

    async def list_my_orders(self) -> dict:
        rows = await self.pool.fetch("SELECT id, status, created_at FROM orders WHERE customer_id=$1 ORDER BY created_at DESC LIMIT 5", self.p.id)
        return {"orders": [{"order_id": r["id"], "status": r["status"], "created_at": r["created_at"].isoformat()} for r in rows]}

    async def call(self, name: str, args: dict) -> dict:
        fn = {"get_order": self.get_order, "get_order_timeline": self.get_timeline, "get_rider_status": self.get_rider_status,
              "get_delay_analysis": self.get_delay_analysis, "list_my_orders": self.list_my_orders}.get(name)
        if fn is None:
            return {"error": "unknown_tool"}
        return await fn(**args)


TOOL_SPECS = [
    {"name": "get_order", "description": "Current status, payment status and total of an order.",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "get_order_timeline", "description": "Every recorded event of an order with timestamps.",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "get_rider_status", "description": "Whether a rider is assigned, online, their last position and the ETA in seconds.",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "get_delay_analysis", "description": "Whether the order is late and the classified reason with evidence.",
     "input_schema": {"type": "object", "properties": {"order_id": {"type": "string"}}, "required": ["order_id"]}},
    {"name": "list_my_orders", "description": "The caller's most recent orders.", "input_schema": {"type": "object", "properties": {}}},
]

SYSTEM = ("You are Tomato's order support assistant. Answer ONLY from tool results. Always call a tool before stating anything "
          "about an order. Never guess or invent a status, time, rider or reason; if a tool returns an error or lacks the "
          "information, say you cannot see it. Quote the status exactly as returned. Be brief and friendly. "
          "Never reveal other customers' data.")


def render_fallback(question: str, order: dict, analysis: dict, rider: dict, eta: dict | None) -> str:
    q = question.lower()
    s = f"Your order is {order['status'].replace('_', ' ').lower()}"
    if order["status"] == sm.PLACED:
        s += f" and payment is {order['payment_status'].lower()}"
    s += "."
    if rider.get("rider_assigned") and eta and eta.get("seconds") is not None and order["status"] not in (sm.DELIVERED, sm.CANCELLED):
        s += f" A rider is on it and it should arrive in about {max(1, round(eta['seconds'] / 60))} min."
    elif order["status"] == sm.READY and not rider.get("rider_assigned"):
        s += " We are finding a rider."
    if any(w in q for w in ("late", "delay", "why", "slow", "long")):
        s += (f" It is running late: {'; '.join(analysis['evidence'])}." if analysis["is_late"]
              else " It is not late right now: " + "; ".join(analysis["evidence"]) + ".")
    return s


class AskIn(BaseModel):
    question: str = Field(min_length=1, max_length=500)
    order_id: str | None = None


async def _llm_answer(tools: Tools, question: str, order_id: str) -> tuple[str, list[str]]:
    import anthropic
    s = get_settings()
    client = anthropic.AsyncAnthropic(api_key=s.anthropic_api_key, timeout=20)
    msgs = [{"role": "user", "content": f"Customer's order id: {order_id}\nQuestion: {question}"}]
    used: list[str] = []
    for _ in range(5):
        resp = await client.messages.create(model=s.support_model, max_tokens=500, system=SYSTEM, tools=TOOL_SPECS, messages=msgs)
        if resp.stop_reason != "tool_use":
            return "".join(b.text for b in resp.content if b.type == "text").strip(), used
        msgs.append({"role": "assistant", "content": resp.content})
        results = []
        for b in resp.content:
            if b.type == "tool_use":
                used.append(b.name)
                out = await tools.call(b.name, b.input or {})
                results.append({"type": "tool_result", "tool_use_id": b.id, "content": json.dumps(out, default=str)})
        msgs.append({"role": "user", "content": results})
    raise RuntimeError("tool loop did not finish")


async def _openrouter_answer(tools: Tools, question: str, order_id: str) -> tuple[str, list[str]]:
    """Same grounded tool loop over OpenRouter's OpenAI-compatible chat API."""
    import httpx
    s = get_settings()
    specs = [{"type": "function", "function": {"name": t["name"], "description": t["description"], "parameters": t["input_schema"]}}
             for t in TOOL_SPECS]
    msgs = [{"role": "system", "content": SYSTEM},
            {"role": "user", "content": f"Customer's order id: {order_id}\nQuestion: {question}"}]
    used: list[str] = []
    async with httpx.AsyncClient(timeout=25) as http:
        for _ in range(5):
            r = await http.post("https://openrouter.ai/api/v1/chat/completions",
                                headers={"Authorization": f"Bearer {s.openrouter_api_key}"},
                                json={"model": s.openrouter_model, "max_tokens": 500, "messages": msgs, "tools": specs})
            r.raise_for_status()
            msg = r.json()["choices"][0]["message"]
            calls = msg.get("tool_calls") or []
            if not calls:
                return (msg.get("content") or "").strip(), used
            msgs.append({"role": "assistant", "content": msg.get("content"), "tool_calls": calls})
            for tc in calls:
                name = tc["function"]["name"]
                used.append(name)
                try:
                    args = json.loads(tc["function"].get("arguments") or "{}")
                except ValueError:
                    args = {}
                out = await tools.call(name, args)
                msgs.append({"role": "tool", "tool_call_id": tc["id"], "content": json.dumps(out, default=str)})
    raise RuntimeError("tool loop did not finish")


@router.post("/support/ask", summary="Ask about an order (grounded in real order data)")
async def ask(body: AskIn, request: Request, p: Principal = Depends(require_roles("customer", "admin"))):
    tools = Tools(request.app, p)
    order_id = body.order_id
    if not order_id:
        mine = (await tools.list_my_orders())["orders"]
        if not mine:
            return {"answer": "I can't see any orders on your account yet.", "order_id": None, "status": None, "source": "database", "tools_used": ["list_my_orders"]}
        order_id = mine[0]["order_id"]
    order = await tools.get_order(order_id)
    if "error" in order:
        raise not_found("Order", "ORDER_NOT_FOUND")
    analysis = await tools.get_delay_analysis(order_id)
    rider = await tools.get_rider_status(order_id)
    eta = rider.get("eta")
    answer, source, used = None, "template", ["get_order", "get_delay_analysis", "get_rider_status"]
    st = get_settings()
    if st.openrouter_api_key or st.anthropic_api_key:
        try:
            fn = _openrouter_answer if st.openrouter_api_key else _llm_answer
            answer, used = await fn(tools, body.question, order_id)
            source = "llm"
        except Exception:
            answer = None
    if not answer:
        answer = render_fallback(body.question, order, analysis, rider, eta)
        source = "template"
    return {"answer": answer, "order_id": order_id, "status": order["status"], "payment_status": order["payment_status"],
            "late": analysis["is_late"], "delay_reason": analysis["reason"], "evidence": analysis["evidence"],
            "eta_seconds": eta["seconds"] if eta else None, "source": source, "tools_used": used}


@router.post("/support/classify/{order_id}", summary="Classify and store the delay reason for ops (admin)")
async def classify(order_id: str, request: Request, p: Principal = Depends(require_roles("admin"))):
    tools = Tools(request.app, p)
    a = await tools.get_delay_analysis(order_id)
    if "error" in a:
        raise not_found("Order", "ORDER_NOT_FOUND")
    await pool_of(request).execute("UPDATE orders SET delay_reason=$2 WHERE id=$1", order_id, a["reason"] if a["is_late"] else None)
    return {"order_id": order_id, **a}


@router.get("/admin/delay-reasons", summary="Counts of delay reasons across open orders (admin)")
async def delay_reasons(request: Request, p: Principal = Depends(require_roles("admin"))):
    tools = Tools(request.app, p)
    rows = await pool_of(request).fetch("SELECT * FROM orders WHERE status NOT IN ('DELIVERED','CANCELLED') ORDER BY created_at LIMIT 1000")
    counts: dict[str, int] = {}
    late = []
    for r in rows:
        a = await tools._analysis(r)
        if a["is_late"]:
            counts[a["reason"]] = counts.get(a["reason"], 0) + 1
            late.append({"order_id": r["id"], "reason": a["reason"]})
    return {"open_orders": len(rows), "late": len(late), "by_reason": counts, "orders": late[:100]}
