import base64
import re

from common import CONSUMER, GRAFANA, PROM, await_commit, check, compose, expect_stock
from common import health_status, http, inventory, prom_query, run, sample_value, send, unique, wait_for

LAG = 'consumer_lag{job="warehouse-lag-exporter",topic="warehouse-events",partition="0"}'
TOTAL = 'sum(events_processed_total{job="warehouse-consumer"})'
REQUIRED = (
    "consumer_lag", "events_processed_total", "event_processing_duration_seconds",
    "cassandra_write_errors_total", "duplicate_events_total", "stale_events_total",
    "dlq_events_total", "consumer_processing_errors_total",
)
GRAFANA_HEADERS = {"Authorization": "Basic " + base64.b64encode(b"admin:admin").decode()}


def verify_grafana():
    dashboard = http(f"{GRAFANA}/api/dashboards/uid/warehouse-overview", headers=GRAFANA_HEADERS)["dashboard"]
    required = {"Consumer lag by partition", "Throughput", "Cassandra write errors"}
    check(required.issubset(panel["title"] for panel in dashboard["panels"]), "Missing required Grafana panels")
    proxy = f"{GRAFANA}/api/datasources/proxy/uid/warehouse-prometheus"
    for panel in dashboard["panels"]:
        for target in panel["targets"]:
            expression = target["expr"]
            source = prom_query(expression, base=proxy, headers=GRAFANA_HEADERS)
            check(bool(source), f"Grafana panel {panel['title']} returned no series for {expression}")


def lag_alert_firing():
    alerts = http(f"{PROM}/api/v1/alerts")["data"]["alerts"]
    return any(alert["labels"]["alertname"] == "HighConsumerLag" and alert["state"] == "firing"
               for alert in alerts)


def demo():
    wait_for("consumer health", lambda: health_status(CONSUMER) == 200)
    metrics = http(f"{CONSUMER}/metrics", raw=True)
    for name in REQUIRED:
        check(re.search(rf"^# TYPE {name} ", metrics, re.MULTILINE), f"Missing metric {name}")
    def counter_snapshot():
        value = sample_value(TOTAL)
        return (value,) if value is not None else None

    baseline = wait_for("Prometheus event counter", counter_snapshot)[0]
    product = unique("MONITORING")
    for minute in range(10):
        ack = send(inventory("PRODUCT_RECEIVED", product, minute, quantity=1))
    await_commit(ack["offset"])
    expect_stock(product, 10)
    wait_for("processed event counter to increase by 10",
             lambda: (sample_value(TOTAL) or 0) >= baseline + 10)
    wait_for("independent lag baseline", lambda: sample_value(LAG) == 0)
    wait_for("positive throughput sample", lambda: (sample_value(
        'sum(rate(events_processed_total{job="warehouse-consumer"}[1m]))') or 0) > 0)
    verify_grafana()

    try:
        compose("stop", "consumer-service")
        for minute in range(10, 25):
            ack = send(inventory("PRODUCT_RECEIVED", product, minute, quantity=1))
        lag = wait_for("15 committed-offset lag while consumer is stopped",
                       lambda: value if (value := sample_value(LAG)) is not None and value >= 15 else None)
        wait_for("HighConsumerLag firing", lag_alert_firing)
        print(f"  Independent exporter reported lag {lag:g} and HighConsumerLag fired", flush=True)
    finally:
        compose("start", "consumer-service")
        wait_for("restored consumer health", lambda: health_status(CONSUMER) == 200)
    await_commit(ack["offset"])
    expect_stock(product, 25)
    wait_for("lag to return to zero", lambda: sample_value(LAG) == 0)
    wait_for("HighConsumerLag to resolve", lambda: not lag_alert_firing())
    print("  Backlog drained, lag returned to zero and HighConsumerLag resolved", flush=True)


if __name__ == "__main__":
    run("Monitoring and consumer lag", demo)
