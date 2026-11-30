from collections import Counter
from dataclasses import dataclass
from datetime import datetime


class BusinessError(ValueError):
    def __init__(self, code, message):
        super().__init__(message)
        self.code = code


class StaleEvent(ValueError):
    pass


@dataclass(frozen=True)
class Stock:
    available: int = 0
    reserved: int = 0
    general_reserved: int = 0
    timestamp: datetime | None = None


@dataclass(frozen=True)
class Order:
    status: str
    items: list[dict]
    created_at: datetime
    completed_at: datetime | None = None


def order_positions(items):
    demand = Counter()
    for item in items:
        demand[item["product_id"], item["zone_id"]] += item["quantity"]
    return demand


def require_fresh(timestamp, previous, entity):
    if previous is not None and timestamp < previous:
        raise StaleEvent(f"{entity} has newer timestamp {previous.isoformat()}")


def plan_changes(event, store):
    """Read a snapshot and return absolute target rows. This function does not write."""
    kind = event.event_type
    timestamp = event.timestamp
    order = None
    target_order = None
    if event.order_id:
        order = store.order(event.order_id)
        if order:
            require_fresh(timestamp, order.completed_at or order.created_at, f"order {event.order_id}")

    if kind == "ORDER_CREATED":
        if order:
            raise BusinessError("INVALID_ORDER_TRANSITION", "Order already exists")
        items = [item.model_dump() for item in event.items]
        positions = order_positions(items)
        deltas = {key: (-q, q, 0) for key, q in positions.items()}
        target_order = Order("CREATED", items, timestamp)
    elif kind == "ORDER_COMPLETED":
        if not order:
            raise BusinessError("UNKNOWN_ORDER", "Order does not exist")
        if order.status != "CREATED":
            raise BusinessError("INVALID_ORDER_TRANSITION", "Order is already completed")
        positions = order_positions(order.items)
        deltas = {key: (0, -q, 0) for key, q in positions.items()}
        target_order = Order("COMPLETED", order.items, order.created_at, timestamp)
    elif kind == "PRODUCT_MOVED":
        deltas = {
            (event.product_id, event.from_zone_id): (-event.quantity, 0, 0),
            (event.product_id, event.to_zone_id): (event.quantity, 0, 0),
        }
    else:
        q = event.quantity or 0
        delta = {
            "PRODUCT_RECEIVED": (q, 0, 0),
            "PRODUCT_SHIPPED": (-q, 0, 0),
            "PRODUCT_RESERVED": (-q, q, q),
            "PRODUCT_RELEASED": (q, -q, -q),
            "INVENTORY_COUNTED": (0, 0, 0),
        }[kind]
        deltas = {(event.product_id, event.zone_id): delta}

    zone_changes = Counter()
    stocks = {key: store.stock(*key) for key in deltas}
    for (product, zone), current in stocks.items():
        require_fresh(timestamp, current.timestamp, f"inventory {product}/{zone}")
    targets = {}
    for key, (available, reserved, general) in deltas.items():
        current = stocks[key]
        a = event.counted_quantity if kind == "INVENTORY_COUNTED" else current.available + available
        r = current.reserved + reserved
        g = current.general_reserved + general
        if a < 0:
            raise BusinessError("INSUFFICIENT_INVENTORY", f"Insufficient available stock for {key}")
        if not 0 <= g <= r:
            raise BusinessError("INSUFFICIENT_RESERVATION", f"Insufficient applicable reservation for {key}")
        targets[key] = Stock(a, r, g, timestamp)
        zone_changes[key[1]] += a + r - current.available - current.reserved

    for zone, change in zone_changes.items():
        capacity = store.capacity(zone)
        if capacity is None:
            raise BusinessError("UNKNOWN_ZONE", f"Unknown zone {zone}")
        if change > 0 and store.zone_used(zone) + change > capacity:
            raise BusinessError("ZONE_CAPACITY_EXCEEDED", f"Capacity exceeded for {zone}")
    return targets, stocks, target_order
