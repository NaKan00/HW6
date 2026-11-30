import json
import os
import subprocess
from datetime import datetime, timedelta, timezone
from pathlib import Path
from time import monotonic, sleep
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, build_opener, ProxyHandler
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[1]
WMS = os.getenv("WAREHOUSE_WMS_URL", "http://127.0.0.1:8000")
CONSUMER = os.getenv("WAREHOUSE_CONSUMER_URL", "http://127.0.0.1:8001")
REGISTRY = os.getenv("WAREHOUSE_REGISTRY_URL", "http://127.0.0.1:8081")
PROM = os.getenv("WAREHOUSE_PROMETHEUS_URL", "http://127.0.0.1:9090")
GRAFANA = os.getenv("WAREHOUSE_GRAFANA_URL", "http://127.0.0.1:3000")
SUBJECT = "warehouse-events-value"
HTTP = build_opener(ProxyHandler({}))


def check(condition, detail):
    if not condition:
        raise AssertionError(detail)


def wait_for(description, predicate, timeout=120):
    deadline = monotonic() + timeout
    last_error = None
    while monotonic() < deadline:
        try:
            result = predicate()
            if result:
                return result
        except (OSError, subprocess.SubprocessError, AssertionError) as error:
            last_error = error
        sleep(1)
    raise TimeoutError(f"Timed out waiting for {description}; last error: {last_error!r}")


def compose(*arguments, timeout=40):
    call = subprocess.run(["docker", "compose", *arguments], cwd=ROOT, encoding="utf-8",
                          capture_output=True, check=True, timeout=timeout)
    return call.stdout


def inspect(kind, *arguments):
    return json.loads(compose("exec", "-T", "wms-service", "python", "-m", "warehouse.inspect_state",
                              kind, *map(str, arguments), timeout=20))


def rows(kind, *arguments):
    return inspect(kind, *arguments)["rows"]


def http(url, body=None, *, post=False, headers=None, raw=False):
    data = json.dumps(body).encode() if body is not None else None
    request = Request(url, data=data, method="POST" if post else "GET",
                      headers={"Content-Type": "application/json", **(headers or {})})
    with HTTP.open(request, timeout=12) as response:
        return response.read().decode() if raw else json.load(response)


def health_status(base):
    try:
        return 200 if http(f"{base}/health")["status"] == "ok" else 503
    except HTTPError as error:
        return error.code
    except URLError:
        return 0


def unique(prefix):
    return f"{prefix}-{uuid4().hex[:12]}"


def event(kind, minute, **fields):
    reference = datetime(2026, 1, 1, 12, tzinfo=timezone.utc)
    return dict(event_id=str(uuid4()), event_type=kind,
                timestamp=(reference + timedelta(minutes=minute)).isoformat(), **fields)


def inventory(kind, product, minute, zone="ZONE-A", **fields):
    return event(kind, minute, product_id=product, zone_id=zone, **fields)


def send(payload, version=2):
    result = http(f"{WMS}/events/v{version}", payload, post=True)
    check(result["event_id"] == payload["event_id"], f"Unexpected publication response: {result}")
    return result


def await_commit(offset):
    return wait_for(f"Kafka commit past offset {offset}", lambda: inspect("offsets")["committed"] > offset)


def process(payload, version=2, outcome="applied"):
    ack = send(payload, version)
    await_commit(ack["offset"])
    history = rows("history", payload["event_id"])
    check(len(history) == 1 and history[0]["outcome"] == outcome, f"Unexpected event history: {history}")
    return ack, history[0]


def expect_stock(product, available, reserved=0, zone="ZONE-A", cl="QUORUM"):
    result = inspect("stock", product, zone, cl)
    stock = result["rows"]
    check(len(stock) == 1 and (stock[0]["available_quantity"], stock[0]["reserved_quantity"])
          == (available, reserved), f"Unexpected {product}/{zone} stock at {cl}: {stock}")
    return stock[0]


def prom_query(expression, base=PROM, **kwargs):
    reply = http(f"{base}/api/v1/query?{urlencode({'query': expression})}", **kwargs)
    check(reply["status"] == "success", f"Prometheus query failed: {reply}")
    return reply["data"]["result"]


def sample_value(expression):
    results = prom_query(expression)
    return float(results[0]["value"][1]) if len(results) == 1 else None


def run(title, scenario):
    scenario()
    print(f"[PASS] {title}", flush=True)
