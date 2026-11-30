from common import CONSUMER, await_commit, check, compose, expect_stock, health_status, inspect
from common import inventory, process, run, send, unique, wait_for


def cluster_status(up, down=0):
    status = compose("exec", "-T", "cassandra-1", "nodetool", "status")
    return status if (sum(line.startswith("UN ") for line in status.splitlines()) == up and
                      sum(line.startswith("DN ") for line in status.splitlines()) == down
                      and "Datacenter: datacenter1" in status) else None


def demo():
    wait_for("three Cassandra nodes UN", lambda: cluster_status(3))
    product = unique("FAILOVER")
    process(inventory("PRODUCT_RECEIVED", product, 0, quantity=200))
    expect_stock(product, 200)
    try:
        compose("stop", "cassandra-2")
        wait_for("Cassandra to observe a down replica", lambda: cluster_status(2, 1))
        process(inventory("PRODUCT_SHIPPED", product, 1, quantity=50))
        expect_stock(product, 150, cl="ONE")
        expect_stock(product, 150, cl="QUORUM")
        all_replicas = inspect("stock", product, "ZONE-A", "ALL")
        check(all_replicas == {"unavailable": True, "required": 3, "alive": 2},
              f"Expected Cassandra ALL unavailable with 2 replicas: {all_replicas}")
        print("  ONE and QUORUM read 150, ALL reported 2/3 live replicas", flush=True)
    finally:
        compose("start", "cassandra-2")
        wait_for("three Cassandra nodes restored", lambda: cluster_status(3))
    expect_stock(product, 150)
    expect_stock(product, 150, cl="ALL")

    waiting_product = unique("QUORUM-RETRY")
    # Health must report a dependency failure even though the worker is still running.
    try:
        compose("stop", "cassandra-2", "cassandra-3", timeout=75)
        wait_for("Cassandra to observe two down replicas", lambda: cluster_status(1, 2))
        wait_for("consumer to respond HTTP 503 without Cassandra quorum",
                 lambda: health_status(CONSUMER) == 503)
        result = inspect("stock", product, "ZONE-A", "QUORUM")
        check(result == {"unavailable": True, "required": 2, "alive": 1}, f"Expected QUORUM failure: {result}")
        waiting = send(inventory("PRODUCT_RECEIVED", waiting_product, 0, quantity=7))
        wait_for("consumer to attempt a Cassandra operation while QUORUM is unavailable",
                 lambda: "Unresolved source record, attempt" in compose("logs", "--no-color", "consumer-service"))
        check(inspect("offsets")["committed"] <= waiting["offset"], "Source offset committed during outage")
        check(inspect("dlq", waiting["offset"]) is None, "Transient outage was sent to DLQ")
        print("  With two replicas down, QUORUM returned unavailable and /health returned 503", flush=True)
    finally:
        compose("start", "cassandra-2", "cassandra-3", timeout=90)
        wait_for("three Cassandra nodes restored", lambda: cluster_status(3))
        wait_for("consumer health restored", lambda: health_status(CONSUMER) == 200)
    await_commit(waiting["offset"])
    expect_stock(waiting_product, 7)
    expect_stock(product, 150)


if __name__ == "__main__":
    run("Cassandra failover", demo)
