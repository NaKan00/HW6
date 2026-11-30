import base64
import json
from datetime import datetime, timezone

from warehouse.config import DLQ


def publish(publisher, message, original, code, reason):
    source = {"topic": message.topic(), "partition": message.partition(), "offset": message.offset()}
    identity = f"{source['topic']}:{source['partition']}:{source['offset']}"
    envelope = {
        "source_id": identity,
        "original_event": original,
        "error_reason": reason,
        "error_code": code,
        "failed_at": datetime.now(timezone.utc).isoformat(),
        "kafka_metadata": source,
    }
    if original is None:
        value = message.value()
        envelope["original_payload_base64"] = base64.b64encode(value).decode() if value is not None else None
    publisher.send(DLQ, identity, json.dumps(envelope, default=lambda value: value.isoformat()).encode())
