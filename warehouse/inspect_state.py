"""Read-only Cassandra and Kafka inspection for the standard-library host demos."""
import json
import sys
from time import monotonic
from uuid import UUID, uuid4

from cassandra import ConsistencyLevel, Unavailable
from cassandra.query import SimpleStatement
from confluent_kafka import Consumer, TopicPartition

from warehouse.config import BROKERS, DLQ, TOPIC
from warehouse.kafka import admin_client, offset_status
from warehouse.state_repository import connect
from warehouse.wire import FRAME

LOOKUPS = {
    "stock": ("inventory_by_product_zone", ("product_id", "zone_id")),
    "product": ("inventory_by_product", ("product_id",)),
    "zone": ("inventory_by_zone", ("zone_id",)),
    "order": ("orders", ("order_id",)),
    "journal": ("processed_events", ("event_id",)),
    "history": ("event_history", ("event_id",)),
    "receipt": ("receipts_by_product", ("product_id", "event_id")),
}


def inspect_cassandra(operation, values):
    table, columns = LOOKUPS[operation]
    consistency = ConsistencyLevel.QUORUM
    if operation == "stock" and len(values) == 3:
        consistency = ConsistencyLevel.name_to_value[values.pop()]
    arguments = [UUID(value) if name == "event_id" else value for name, value in
                 zip(columns, values, strict=True)]
    filters = " AND ".join(f"{column}=%s" for column in columns)
    cluster, session = connect()
    try:
        statement = SimpleStatement(f"SELECT * FROM {table} WHERE {filters}", consistency_level=consistency)
        return {"rows": [row._asdict() for row in session.execute(statement, arguments)]}
    except Unavailable as error:
        return {"unavailable": True, "required": error.required_replicas, "alive": error.alive_replicas}
    finally:
        cluster.shutdown()


def inspect_kafka(operation, value):
    if operation == "offsets":
        latest, committed = offset_status(admin_client())
        return {"latest": latest, "committed": committed}
    consumer = Consumer({"bootstrap.servers": BROKERS, "group.id": f"warehouse-inspect-{uuid4()}",
                         "enable.auto.commit": False, "enable.auto.offset.store": False})
    try:
        topic = DLQ if operation == "dlq" else TOPIC
        earliest, latest = consumer.get_watermark_offsets(TopicPartition(topic, 0), timeout=3)
        offset = earliest if operation == "dlq" else int(value)
        consumer.assign([TopicPartition(topic, 0, offset)])
        deadline = monotonic() + 4
        while offset < latest and monotonic() < deadline:
            message = consumer.poll(0.3)
            if message is None:
                continue
            if message.error():
                raise RuntimeError(message.error())
            offset = message.offset() + 1
            if operation == "wire":
                magic, schema_id = FRAME.unpack_from(message.value())
                return {"magic": magic, "schema_id": schema_id, "offset": message.offset()}
            envelope = json.loads(message.value())
            if envelope["kafka_metadata"]["offset"] == int(value):
                return envelope
        return None
    finally:
        consumer.close()


if __name__ == "__main__":
    kind, *args = sys.argv[1:]
    result = (inspect_cassandra(kind, args) if kind in LOOKUPS else
              inspect_kafka(kind, args[0] if args else None))
    print(json.dumps(result, default=str))
