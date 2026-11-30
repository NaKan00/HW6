import re

from common import CONSUMER, await_commit, check, compose, expect_stock, health_status
from common import http, inspect, inventory, process, rows, run, send, unique, wait_for


def duplicates():
    product = unique("DEDUP")
    receipt = inventory("PRODUCT_RECEIVED", product, 0, quantity=50)
    process(receipt)
    def duplicate_count():
        metric = re.search(r"^duplicate_events_total (\S+)",
                           http(f"{CONSUMER}/metrics", raw=True), re.MULTILINE)
        check(metric is not None, "Duplicate metric is missing")
        return float(metric[1])

    baseline = duplicate_count()
    duplicate = send(receipt)
    await_commit(duplicate["offset"])
    wait_for("duplicate counter to increase", lambda: duplicate_count() > baseline)
    expect_stock(product, 50)
    collision = send({**receipt, "quantity": 51})
    await_commit(collision["offset"])
    rejected = inspect("dlq", collision["offset"])
    check(rejected and rejected["error_code"] == "EVENT_ID_REUSED", f"Event ID reuse was accepted: {rejected}")
    expect_stock(product, 50)


def crash_recovery():
    for stage in ("before_batch", "after_batch", "after_complete"):
        product = unique("REPLAY")
        receipt = inventory("PRODUCT_RECEIVED", product, 0, quantity=50)
        event_id = receipt["event_id"]
        compose("exec", "-T", "consumer-service", "touch", f"/tmp/{stage}-{event_id}")
        ack = send(receipt)
        await_commit(ack["offset"])
        wait_for("consumer after injected crash", lambda: health_status(CONSUMER) == 200)
        history = rows("history", event_id)[0]
        journal = rows("journal", event_id)[0]
        check(history["source_offset"] == ack["offset"] and journal["status"] == "COMPLETED",
              f"Original offset did not recover: {journal}")
        check(f"event_id={event_id} injected crash at {stage}" in compose("logs", "--no-color", "consumer-service"),
              f"Expected crash checkpoint {stage} was not observed")
        expect_stock(product, 50)
        await_commit(send(receipt)["offset"])
        expect_stock(product, 50)


def demo():
    duplicates()
    crash_recovery()


if __name__ == "__main__":
    run("Idempotency", demo)
