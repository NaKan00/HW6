from datetime import datetime, timedelta, timezone

import pytest
from pydantic import ValidationError

from warehouse.domain import BusinessError, Order, StaleEvent, Stock, plan_changes
from warehouse.event_handler import make_plan
from warehouse.models import Event

NOW = datetime(2026, 1, 1, tzinfo=timezone.utc)


class Store:
    def __init__(self):
        self.stocks = {("P", "ZONE-A"): Stock(100, 30, 20, NOW),
                       ("P", "ZONE-B"): Stock(3, 0, 0, NOW),
                       ("Q", "ZONE-A"): Stock(25, 0, 0, NOW)}
        self.orders = {}
        self.capacities = {"ZONE-A": 200, "ZONE-B": 200}

    def stock(self, product, zone):
        return self.stocks.get((product, zone), Stock())

    def order(self, order_id):
        return self.orders.get(order_id)

    def capacity(self, zone):
        return self.capacities.get(zone)

    def zone_used(self, zone):
        return sum(s.available + s.reserved for (_, z), s in self.stocks.items() if z == zone)

    def product_totals(self, product):
        stocks = [s for (p, _), s in self.stocks.items() if p == product]
        return sum(s.available for s in stocks), sum(s.reserved for s in stocks)


def inventory(kind, **overrides):
    return Event(event_type=kind, **{"product_id": "P", "zone_id": "ZONE-A",
                                    "timestamp": NOW, **overrides})


def order_event(kind, **fields):
    return Event(event_type=kind, order_id="O", timestamp=NOW, **fields)


@pytest.mark.parametrize(("kind", "fields", "expected"), [
    ("PRODUCT_RECEIVED", {"quantity": 10}, (110, 30, 20)),
    ("PRODUCT_SHIPPED", {"quantity": 10}, (90, 30, 20)),
    ("PRODUCT_RESERVED", {"quantity": 10}, (90, 40, 30)),
    ("PRODUCT_RELEASED", {"quantity": 10}, (110, 20, 10)),
    ("INVENTORY_COUNTED", {"counted_quantity": 0}, (0, 30, 20)),
])
def test_single_position_handlers_and_equal_timestamp(kind, fields, expected):
    states, _, order = plan_changes(inventory(kind, **fields), Store())
    assert states["P", "ZONE-A"] == Stock(*expected, NOW)
    assert order is None


def test_move_preserves_physical_stock_and_updates_projections():
    move = Event(event_type="PRODUCT_MOVED", product_id="P", from_zone_id="ZONE-A",
                 to_zone_id="ZONE-B", quantity=20, timestamp=NOW)
    store = Store()
    states, old, _ = plan_changes(move, store)
    assert states["P", "ZONE-A"].available == 80
    assert states["P", "ZONE-B"].available == 23
    assert sum(s.available + s.reserved for s in states.values()) == sum(
        s.available + s.reserved for s in old.values())
    plan = make_plan(move, store, 30, 2, 2)
    stock_rows = [table for table, _ in plan["rows"] if table.startswith("inventory_")]
    assert all(stock_rows.count(table) == 2 for table in set(stock_rows))
    assert len(set(stock_rows)) == 3
    assert plan["totals"] == [["P", 103, 30]]


def test_multi_position_order_coalesces_identical_positions_and_completes():
    store = Store()
    items = [{"product_id": product, "zone_id": "ZONE-A", "quantity": quantity}
             for product, quantity in [("P", 5), ("Q", 6), ("P", 10)]]
    states, _, order = plan_changes(order_event("ORDER_CREATED", items=items), store)
    assert states["P", "ZONE-A"] == Stock(85, 45, 20, NOW)
    assert states["Q", "ZONE-A"] == Stock(19, 6, 0, NOW)
    assert order == Order("CREATED", items, NOW)
    store.orders["O"] = order
    store.stocks.update(states)
    states, _, order = plan_changes(order_event("ORDER_COMPLETED"), store)
    assert order.status == "COMPLETED"
    assert order.completed_at == NOW
    assert states["P", "ZONE-A"] == Stock(85, 30, 20, NOW)
    assert states["Q", "ZONE-A"] == Stock(19, 0, 0, NOW)
    store.orders["O"] = order
    with pytest.raises(BusinessError, match="already completed"):
        plan_changes(order_event("ORDER_COMPLETED"), store)


@pytest.mark.parametrize(("kind", "zone", "quantity", "code"), [
    ("PRODUCT_SHIPPED", "ZONE-A", 101, "INSUFFICIENT_INVENTORY"),
    ("PRODUCT_RESERVED", "ZONE-A", 101, "INSUFFICIENT_INVENTORY"),
    ("PRODUCT_RELEASED", "ZONE-A", 21, "INSUFFICIENT_RESERVATION"),
    ("PRODUCT_RECEIVED", "ZONE-A", 46, "ZONE_CAPACITY_EXCEEDED"),
    ("PRODUCT_RECEIVED", "UNKNOWN", 1, "UNKNOWN_ZONE"),
])
def test_business_rejections(kind, zone, quantity, code):
    with pytest.raises(BusinessError) as rejected:
        plan_changes(inventory(kind, zone_id=zone, quantity=quantity), Store())
    assert rejected.value.code == code


def test_invalid_order_leaves_no_stock_or_order_mutations():
    order = order_event("ORDER_CREATED", items=[
        dict(product_id="P", zone_id="ZONE-A", quantity=10),
        dict(product_id="Q", zone_id="ZONE-A", quantity=100),
    ])
    plan = make_plan(order, Store(), 50, 2, 2)
    assert plan["outcome"] == "dlq"
    assert [table for table, _ in plan["rows"]] == ["event_history"]
    assert plan["totals"] == []


def test_unknown_order():
    with pytest.raises(BusinessError, match="does not exist"):
        plan_changes(order_event("ORDER_COMPLETED"), Store())


def test_stale_move_checks_destination_and_ignores_entire_event():
    store = Store()
    store.stocks["P", "ZONE-B"] = Stock(3, timestamp=NOW + timedelta(minutes=1))
    move = Event(event_type="PRODUCT_MOVED", product_id="P", from_zone_id="ZONE-A",
                 to_zone_id="ZONE-B", quantity=5, timestamp=NOW)
    with pytest.raises(StaleEvent, match="ZONE-B"):
        plan_changes(move, store)
    plan = make_plan(move, store, 55, 1, 1)
    assert plan["outcome"] == "stale"
    assert [table for table, _ in plan["rows"]] == ["event_history"]


@pytest.mark.parametrize("fields", [{"quantity": -5}, {}, {"quantity": 0}, {"quantity": True}])
def test_required_and_positive_quantity(fields):
    with pytest.raises(ValidationError):
        inventory("PRODUCT_RECEIVED", **fields)
