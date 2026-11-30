import json
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from cassandra import ConsistencyLevel
from cassandra.query import BatchType
from fastapi.testclient import TestClient

from test_domain import Store, inventory
from warehouse import consumer, consumer_api
from warehouse.consumer import commit, handle, resolve
from warehouse.domain import BusinessError, Stock
from warehouse.event_handler import make_plan, process
from warehouse.state_repository import Repository, WRITE_EPOCH


class JournalStore(Store):
    def __init__(self):
        super().__init__()
        self.entry = None
        self.applied = []

    def journal(self, event_id):
        return self.entry

    def save_plan(self, event_id, fingerprint, plan, offset):
        self.entry = SimpleNamespace(status="PENDING", fingerprint=fingerprint,
                                     mutation_plan=json.dumps(plan))

    def apply(self, plan):
        self.applied.append(plan)
        record = next(record for table, record in plan["rows"] if table == "inventory_by_product_zone")
        self.stocks["P", "ZONE-A"] = Stock(record["available_quantity"])

    def complete(self, event_id):
        self.entry.status = "COMPLETED"


@pytest.mark.parametrize("stage", ["before_batch", "after_batch", "after_complete"])
def test_crash_and_replay_uses_absolute_plan(stage):
    store = JournalStore()
    store.capacities["ZONE-A"] = 300
    event = inventory("PRODUCT_RECEIVED", quantity=50)

    def injected(checkpoint, _):
        if stage == checkpoint:
            raise TimeoutError("injected crash")

    with pytest.raises(TimeoutError):
        process(event, store, 7, 1, 1, Mock(), injected)
    frozen = json.loads(store.entry.mutation_plan)
    assert frozen["write_timestamp"] == WRITE_EPOCH + 7
    result = process(event, store, 8, 2, 2, Mock(), Mock())
    assert result == ("duplicate" if stage == "after_complete" else "applied")
    assert all(plan == frozen for plan in store.applied)
    assert store.stock("P", "ZONE-A").available == 150
    assert process(event, store, 9, 1, 1, Mock(), Mock()) == "duplicate"
    changed = event.model_copy(update={"quantity": 51})
    with pytest.raises(BusinessError, match="different payload"):
        process(changed, store, 10, 1, 1, Mock(), Mock())


def test_logged_batch_binds_all_rows_with_same_write_timestamp():
    repository = Repository(Mock())
    repository.prepared = Mock(side_effect=lambda query: query.replace("?", "%s"))
    plan = make_plan(inventory("PRODUCT_RECEIVED", quantity=10), Store(), 7, 2, 2)
    batch = repository.batch(plan)
    assert batch.batch_type == BatchType.LOGGED
    assert batch.consistency_level == ConsistencyLevel.QUORUM
    statements = [query for _, query, _ in batch._statements_and_parameters]
    for table in ("products", "inventory_by_product_zone", "inventory_by_zone",
                  "inventory_by_product", "event_history", "receipts_by_product"):
        assert any(f"INTO {table} (" in query for query in statements)
    assert len(statements) == 7
    assert all(str(WRITE_EPOCH + 7) in query for query in statements)
    assert "total_available" in statements[-1]


def kafka_message():
    message = Mock()
    message.topic.return_value = "warehouse-events"
    message.offset.return_value = 42
    message.partition.return_value = 0
    message.value.return_value = b"wire"
    return message


def ready_client():
    return Mock(commit=Mock(return_value=[SimpleNamespace(error=None, offset=43)]))


def test_manual_commit_means_next_offset():
    client, message = ready_client(), kafka_message()
    assert commit(client, message)
    client.commit.assert_called_once_with(message=message, asynchronous=False)
    client.commit.return_value[0].offset = 42
    with pytest.raises(RuntimeError, match="next source offset"):
        commit(client, message)


def test_transient_storage_failure_retries_before_committing(monkeypatch):
    store, registry, publisher, client = Mock(), Mock(), Mock(), ready_client()
    message = kafka_message()
    event = inventory("PRODUCT_RECEIVED", quantity=50)
    registry.decode.return_value = (event.model_dump(), 1, 1)
    stages = []

    def process(*_):
        stages.append("apply")
        if len(stages) == 1:
            raise TimeoutError("transient Cassandra write error")
        return "applied"

    monkeypatch.setattr(consumer, "process", process)
    client.commit.side_effect = lambda **_: stages.append("commit") or client.commit.return_value
    handle(client, message, store, registry, publisher, Mock(is_set=lambda: False))
    assert stages == ["apply", "apply", "commit"]
    publisher.send.assert_not_called()


def test_exhausted_retry_never_commits(monkeypatch):
    client = ready_client()
    monkeypatch.setattr(consumer, "resolve", Mock(side_effect=TimeoutError))
    with pytest.raises(TimeoutError):
        handle(client, kafka_message(), Mock(), Mock(), Mock(), Mock(is_set=lambda: False))
    client.commit.assert_not_called()
    assert consumer.resolve.call_count == 5


def test_dlq_acknowledgement_precedes_source_commit():
    error = inventory("PRODUCT_SHIPPED", quantity=5).model_dump(mode="json")
    error["quantity"] = -5
    registry, store, publisher, client = Mock(), JournalStore(), Mock(), ready_client()
    registry.decode.return_value = (error, 2, 2)
    stages = []

    def send(*args):
        envelope = json.loads(args[-1])
        assert envelope["original_event"] == error
        stages.append("dlq")
        if len(stages) == 1:
            raise TimeoutError("DLQ acknowledgement missing")

    publisher.send.side_effect = send
    client.commit.side_effect = lambda **_: stages.append("commit") or client.commit.return_value
    handle(client, kafka_message(), store, registry, publisher, Mock(is_set=lambda: False))
    assert stages == ["dlq", "dlq", "commit"]
    assert store.entry.status == "COMPLETED"
    assert store.applied == []


def test_corrupt_binary_payload_preserved_in_dlq():
    from warehouse.wire import DecodeError
    registry, publisher = Mock(), Mock()
    registry.decode.side_effect = DecodeError("bad frame")
    assert resolve(kafka_message(), Mock(), registry, publisher) == (None, None, "dlq")
    envelope = json.loads(publisher.send.call_args.args[-1])
    assert envelope["original_payload_base64"] == "d2lyZQ=="
    assert envelope["error_code"] == "DECODE_ERROR"


def test_health_requires_live_worker_kafka_and_quorum(monkeypatch):
    require_topic = Mock()
    monkeypatch.setattr(consumer_api, "require_topic", require_topic)
    api = consumer_api.app
    api.state.store, api.state.admin, api.state.worker = Mock(), Mock(), Mock()
    client = TestClient(api)
    assert client.get("/health").status_code == 200
    api.state.store.health.side_effect = TimeoutError
    assert client.get("/health").status_code == 503
    api.state.store.health.side_effect = None
    require_topic.side_effect = RuntimeError
    assert client.get("/health").status_code == 503
    require_topic.side_effect = None
    api.state.worker.is_alive.return_value = False
    assert client.get("/health").status_code == 503
