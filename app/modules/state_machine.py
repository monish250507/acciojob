"""Pure order state machine. No I/O, so every rule is unit-testable."""
from dataclasses import dataclass

from ..errors import AppError, conflict, forbidden

PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED = (
    "PLACED", "ACCEPTED", "READY", "PICKED_UP", "DELIVERED", "CANCELLED")
STATUSES = (PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED)
TERMINAL = {DELIVERED, CANCELLED}
ACTIVE_RIDER_STATES = (READY, PICKED_UP)  # states in which an assigned rider is "carrying" the order

# (from, to) -> who may request it. "owner" = restaurant of the order / customer of the order / assigned rider.
RULES: dict[tuple[str, str], tuple[str, ...]] = {
    (PLACED, ACCEPTED): ("restaurant", "admin"),
    (ACCEPTED, READY): ("restaurant", "admin"),
    (READY, PICKED_UP): ("rider", "admin"),
    (PICKED_UP, DELIVERED): ("rider", "admin"),
    (PLACED, CANCELLED): ("customer", "restaurant", "admin"),
    (ACCEPTED, CANCELLED): ("customer", "restaurant", "admin"),
    (READY, CANCELLED): ("restaurant", "admin"),
}


@dataclass(frozen=True)
class Actor:
    id: str
    role: str


def _is_owner(order: dict, actor: Actor) -> bool:
    return (
        (actor.role == "restaurant" and order["restaurant_id"] == actor.id)
        or (actor.role == "customer" and order["customer_id"] == actor.id)
        or (actor.role == "rider" and order.get("rider_id") == actor.id)
        or actor.role == "admin"
    )


def allowed_next(order: dict, actor: Actor) -> list[str]:
    return sorted(
        to for (frm, to), roles in RULES.items()
        if frm == order["status"] and actor.role in roles and _is_owner(order, actor)
    )


def check_transition(order: dict, to: str, actor: Actor) -> str:
    """Returns 'NOOP' for an idempotent repeat, 'APPLY' for a legal move, else raises AppError."""
    if to not in STATUSES:
        raise AppError(422, "VALIDATION_ERROR", f"Unknown status {to}", {"allowed_values": list(STATUSES)})
    frm = order["status"]

    # An actor with no business with this order gets 403 whatever they ask for.
    if not _is_owner(order, actor):
        raise forbidden("You are not a party to this order")

    if frm == to:
        # Retried request from someone who could have made this move: harmless no-op.
        if any(t == to and actor.role in roles for (f, t), roles in RULES.items()):
            return "NOOP"
        raise conflict("ILLEGAL_TRANSITION", f"Order is already {frm}", current=frm, allowed=allowed_next(order, actor))

    roles = RULES.get((frm, to))
    if roles is None:
        raise conflict("ILLEGAL_TRANSITION", f"Cannot move from {frm} to {to}",
                       current=frm, requested=to, allowed=allowed_next(order, actor))
    if actor.role not in roles:
        raise forbidden(f"Role {actor.role} cannot move an order from {frm} to {to}")

    # Guards
    if to == ACCEPTED and order["payment_status"] != "PAID":
        raise conflict("PAYMENT_REQUIRED", "Order cannot be accepted before payment succeeds", payment_status=order["payment_status"])
    if to == PICKED_UP and not order.get("rider_id"):
        raise conflict("NO_RIDER_ASSIGNED", "Order has no rider assigned yet")
    return "APPLY"


def timestamp_column(to: str) -> str | None:
    return {ACCEPTED: "accepted_at", READY: "ready_at", PICKED_UP: "picked_up_at",
            DELIVERED: "delivered_at", CANCELLED: "cancelled_at"}.get(to)
