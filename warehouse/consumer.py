import logging
import os
import signal
import time
from pathlib import Path
from uuid import UUID

from confluent_kafka import Consumer, KafkaException
from pydantic import ValidationError

from warehouse import dlq
from warehouse.config import BROKERS, GROUP, TOPIC
from warehouse.domain import BusinessError
from warehouse.event_handler import process, process_invalid
from warehouse.kafka import Publisher
from warehouse.models import Event
from warehouse.monitoring import DLQ_EVENTS, DUPLICATES, DURATION, ERRORS, EVENTS, STALE
from warehouse.wire import DecodeError, Registry

log = logging.getLogger("uvicorn.error")


def checkpoint(stage, event_id):
    if os.getenv("ENABLE_WAREHOUSE_DEMOS") == "1":
        flag = Path(f"/tmp/{stage}-{event_id}")
        if flag.is_file():
            flag.unlink()
            log.warning("event_id=%s injected crash at %s", event_id, stage)
            os._exit(86)


def resolve(message, store, registry, publisher):
    original = None

    def publish_error(code, reason):
        dlq.publish(publisher, message, original, code, reason)

    try:
        original, schema_id, version = registry.decode(message.value())
    except DecodeError as error:
        publish_error("DECODE_ERROR", str(error))
        return None, None, "dlq"
    event_id, event_type = original.get("event_id"), original.get("event_type")
    try:
        try:
            event = Event.model_validate({**original, "supplier_id": original.get("supplier_id")})
        except ValidationError as error:
            try:
                uuid = UUID(event_id)
            except (ValueError, TypeError, AttributeError):
                publish_error("VALIDATION_ERROR", str(error))
                outcome = "dlq"
            else:
                outcome = process_invalid(uuid, original, str(error), store, message.offset(),
                                          publish_error, checkpoint)
        else:
            outcome = process(event, store, message.offset(), schema_id, version, publish_error, checkpoint)
    except BusinessError as error:
        publish_error(error.code, str(error))
        outcome = "dlq"
    return event_id, event_type, outcome


def retry(operation, stop):
    for attempt in range(5):
        if stop.is_set():
            return None
        try:
            return operation()
        except Exception:
            ERRORS.inc()
            if attempt == 4:
                raise
            log.exception("Unresolved source record, attempt %s of 5", attempt + 1)
            stop.wait(0.25 * 2**attempt)
    return None


def commit(consumer, message):
    offsets = consumer.commit(message=message, asynchronous=False)
    for offset in offsets:
        if offset.error:
            raise KafkaException(offset.error)
    if len(offsets) != 1 or offsets[0].offset != message.offset() + 1:
        raise RuntimeError("Kafka did not confirm the next source offset")
    return True


def handle(consumer, message, store, registry, publisher, stop):
    started = time.monotonic()
    result = retry(lambda: resolve(message, store, registry, publisher), stop)
    if result is None or not retry(lambda: commit(consumer, message), stop):
        return
    event_id, event_type, outcome = result
    if outcome == "applied":
        EVENTS.labels(event_type).inc()
    else:
        {"duplicate": DUPLICATES, "stale": STALE, "dlq": DLQ_EVENTS}[outcome].inc()
    duration = time.monotonic() - started
    DURATION.observe(duration)
    log.info("event_id=%s event_type=%s partition=%s offset=%s result=%s duration=%.3fs",
             event_id, event_type, message.partition(), message.offset(), outcome, duration)


def run(store, stop):
    consumer = None
    registry = Registry()
    try:
        registry.load()
        publisher = Publisher()
        consumer = Consumer({
            "bootstrap.servers": BROKERS, "group.id": GROUP,
            "enable.auto.commit": False, "enable.auto.offset.store": False,
            "auto.offset.reset": "earliest", "max.poll.interval.ms": 900_000,
            "socket.timeout.ms": 5000,
        })
        consumer.subscribe([TOPIC])
        while not stop.is_set():
            message = consumer.poll(1)
            if message is None:
                continue
            if message.error():
                raise KafkaException(message.error())
            handle(consumer, message, store, registry, publisher, stop)
    except Exception:
        log.exception("Consumer stopped with its current source offset unresolved")
        if not stop.is_set():
            # A fresh group session resumes from Kafka's last durable commit.
            os.kill(os.getpid(), signal.SIGTERM)
    finally:
        if consumer is not None:
            consumer.close()
        registry.http.close()
