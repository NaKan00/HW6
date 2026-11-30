from urllib.error import HTTPError
from urllib.parse import urlencode

from common import CONSUMER, WMS, await_commit, check, expect_stock, health_status, http, event, rows
from common import inspect, inventory, process, run, send, unique, wait_for


def demo():
    product = unique("DLQ")
    process(inventory("PRODUCT_RECEIVED", product, 0, quantity=25))
    bad = inventory("PRODUCT_SHIPPED", product, 1, quantity=-5)
    try:
        send(bad)
    except HTTPError as error:
        check(error.code == 422, f"Unexpected response to invalid event: {error.code}")
    else:
        raise AssertionError("Normal endpoint accepted an invalid quantity")
    query = urlencode({"event_id": bad["event_id"], "product_id": product})
    ack = http(f"{WMS}/demo/invalid-shipment?{query}", post=True)
    await_commit(ack["offset"])
    record = wait_for("DLQ record", lambda: inspect("dlq", ack["offset"]), timeout=30)
    original = record["original_event"]
    expected_fields = {"event_id", "event_type", "timestamp", "product_id", "zone_id", "from_zone_id",
                       "to_zone_id", "quantity", "counted_quantity", "order_id", "items", "supplier_id"}
    check(set(original) == expected_fields, f"Original event fields lost: {original}")
    check(original["event_id"] == bad["event_id"] and original["quantity"] == -5 and
          original["product_id"] == product, f"Incorrect original event: {original}")
    check(record["error_code"] == "VALIDATION_ERROR" and record["error_reason"] and record["failed_at"]
          and record["source_id"] == f"warehouse-events:0:{ack['offset']}", f"Invalid envelope: {record}")
    check(record["kafka_metadata"] == {"topic": "warehouse-events", "partition": 0, "offset": ack["offset"]},
          f"Incorrect Kafka metadata: {record}")
    expect_stock(product, 25)
    order_id = unique("REJECTED")
    ack, _ = process(event("ORDER_CREATED", 2, order_id=order_id, items=[
        {"product_id": product, "zone_id": "ZONE-A", "quantity": 5},
        {"product_id": unique("EMPTY"), "zone_id": "ZONE-B", "quantity": 10},
    ]), outcome="dlq")
    check(inspect("dlq", ack["offset"])["error_code"] == "INSUFFICIENT_INVENTORY",
          "Unfulfillable order did not reach DLQ")
    check(rows("order", order_id) == [], "Unfulfillable order was persisted")
    expect_stock(product, 25)
    process(inventory("PRODUCT_SHIPPED", product, 3, quantity=1))
    expect_stock(product, 24)
    check(health_status(CONSUMER) == 200, "Consumer stopped after DLQ publication")


if __name__ == "__main__":
    run("Dead Letter Queue", demo)
