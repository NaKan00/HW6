import io
import json
from pathlib import Path

import pytest
from fastavro import parse_schema, schemaless_reader

from test_domain import inventory
from warehouse.wire import DecodeError, FRAME, Registry


def local_registry():
    registry = Registry()
    for version, schema_id in ((1, 17), (2, 23)):
        writer = parse_schema(json.loads(Path(f"schemas/warehouse_event_v{version}.avsc").read_text()))
        registry.by_id[schema_id] = version, writer
        registry.by_version[version] = schema_id, writer
    return registry


def test_independent_writer_ids_and_v2_can_read_v1():
    registry = local_registry()
    event = inventory("PRODUCT_RECEIVED", quantity=5).model_dump()
    event["event_id"] = str(event["event_id"])
    v1 = registry.encode(event, 1)
    event["supplier_id"] = "SUP-001"
    v2 = registry.encode(event, 2)
    assert FRAME.unpack_from(v1) == (0, 17)
    assert FRAME.unpack_from(v2) == (0, 23)
    original, _, version = registry.decode(v1)
    assert version == 1
    assert "supplier_id" not in original
    original, _, version = registry.decode(v2)
    assert version == 2
    assert original["supplier_id"] == "SUP-001"
    result = schemaless_reader(io.BytesIO(v1[5:]), registry.by_version[1][1], registry.by_version[2][1])
    assert result["supplier_id"] is None


@pytest.mark.parametrize("payload", [None, b"bad", b"\x01\x00\x00\x00\x11", FRAME.pack(0, 17)])
def test_bad_frame_or_truncated_record(payload):
    with pytest.raises(DecodeError):
        local_registry().decode(payload)
