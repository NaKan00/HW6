from threading import Event
from time import monotonic

from confluent_kafka import KafkaError, KafkaException, Producer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic, OffsetSpec
from confluent_kafka import ConsumerGroupTopicPartitions

from warehouse.config import BROKERS, DLQ, GROUP, TOPIC


def admin_client():
    return AdminClient({"bootstrap.servers": BROKERS, "socket.timeout.ms": 4000})


def init_topics(admin):
    futures = admin.create_topics(
        [NewTopic(topic, num_partitions=1, replication_factor=1) for topic in (TOPIC, DLQ)],
        request_timeout=15,
    )
    for future in futures.values():
        try:
            future.result(timeout=16)
        except KafkaException as error:
            if error.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise
    for topic in (TOPIC, DLQ):
        require_topic(admin, topic)


def require_topic(admin, topic=TOPIC):
    info = admin.list_topics(timeout=2).topics.get(topic)
    if info is None or info.error or set(info.partitions) != {0} or info.partitions[0].leader < 0:
        raise RuntimeError(f"Expected one partition with an elected leader for {topic}")


def offset_status(admin):
    partition = TopicPartition(TOPIC, 0)
    latest = admin.list_offsets({partition: OffsetSpec.latest()}, request_timeout=2)[partition].result(3).offset
    offsets = admin.list_consumer_group_offsets(
        [ConsumerGroupTopicPartitions(GROUP, [partition])], request_timeout=2,
    )[GROUP].result(3).topic_partitions
    if offsets[0].error:
        raise KafkaException(offsets[0].error)
    committed = offsets[0].offset
    if committed < 0:
        committed = admin.list_offsets(
            {partition: OffsetSpec.earliest()}, request_timeout=2,
        )[partition].result(3).offset
    return latest, committed


class Publisher:
    def __init__(self):
        self.client = Producer({
            "bootstrap.servers": BROKERS, "acks": "all", "enable.idempotence": True,
            "retries": 5, "retry.backoff.ms": 100, "retry.backoff.max.ms": 1600,
            "delivery.timeout.ms": 6000, "request.timeout.ms": 3000,
        })

    def send(self, topic, key, value):
        finished = Event()
        result = []

        def delivered(error, message):
            result.append((error, message))
            finished.set()

        self.client.produce(topic, key=key, value=value, on_delivery=delivered)
        # Producer is thread safe. Poll only until this message gets its own callback.
        deadline = monotonic() + 7
        while not finished.is_set() and monotonic() < deadline:
            self.client.poll(0.1)
        if not finished.is_set():
            raise TimeoutError(f"No delivery acknowledgement for {topic}")
        error, message = result[0]
        if error:
            raise KafkaException(error)
        return message
