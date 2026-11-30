from prometheus_client import Counter, Gauge, Histogram

from warehouse.config import TOPIC
from warehouse.kafka import offset_status

LAG = Gauge("consumer_lag", "Latest Kafka offset minus committed group offset", ["topic", "partition"])
EVENTS = Counter("events_processed_total", "Warehouse mutations durably applied", ["event_type"])
DURATION = Histogram("event_processing_duration_seconds", "Time to resolve and commit a source message")
WRITES = Counter("cassandra_write_errors_total", "Failed Cassandra journal and mutation writes")
DUPLICATES = Counter("duplicate_events_total", "Recognized and committed duplicate events")
STALE = Counter("stale_events_total", "Audited and committed stale events")
DLQ_EVENTS = Counter("dlq_events_total", "Source messages resolved via acknowledged DLQ")
ERRORS = Counter("consumer_processing_errors_total", "Recoverable processing or offset commit errors")


def refresh_lag(admin):
    latest, committed = offset_status(admin)
    LAG.labels(TOPIC, "0").set(max(0, latest - committed))
