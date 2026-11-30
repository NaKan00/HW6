import io
import json
import struct
from pathlib import Path

import httpx
from fastavro import parse_schema, schemaless_reader, schemaless_writer

from warehouse.config import REGISTRY, SUBJECT

FRAME = struct.Struct(">BI")


class DecodeError(ValueError):
    pass


class Registry:
    def __init__(self, url=REGISTRY):
        self.http = httpx.Client(base_url=url, timeout=4, trust_env=False)
        self.by_version = {}
        self.by_id = {}

    def request(self, method, path, **kwargs):
        return self.http.request(method, path, **kwargs).raise_for_status().json()

    def register(self):
        subject = f"/subjects/{SUBJECT}/versions"
        schemas = {
            version: {"schema": Path(f"schemas/warehouse_event_v{version}.avsc").read_text()}
            for version in (1, 2)
        }
        first = self.request("POST", subject, json=schemas[1])
        self.request("PUT", f"/config/{SUBJECT}", json={"compatibility": "BACKWARD"})
        compatibility = self.request("POST", f"/compatibility{subject}/1", json=schemas[2])
        if not compatibility["is_compatible"]:
            raise RuntimeError("Warehouse V2 must be backward compatible with V1")
        second = self.request("POST", subject, json=schemas[2])
        self.load()
        if [self.by_version[v][0] for v in (1, 2)] != [first["id"], second["id"]]:
            raise RuntimeError("Unexpected Warehouse writer schema versions")
        print(f"Warehouse schema IDs: V1={first['id']}, V2={second['id']}")

    def load(self):
        versions = {}
        ids = {}
        for version in (1, 2):
            entry = self.request("GET", f"/subjects/{SUBJECT}/versions/{version}")
            schema = parse_schema(json.loads(entry["schema"]))
            schema_id = entry["id"]
            versions[version] = schema_id, schema
            ids[schema_id] = version, schema
        if len(ids) != 2:
            raise RuntimeError("Expected distinct writer schema IDs")
        self.by_version, self.by_id = versions, ids

    def encode(self, record, version):
        schema_id, writer = self.by_version[version]
        buffer = io.BytesIO()
        buffer.write(FRAME.pack(0, schema_id))
        schemaless_writer(buffer, writer, record)
        return buffer.getvalue()

    def decode(self, payload):
        if payload is None or len(payload) < FRAME.size:
            raise DecodeError("Missing Confluent Avro header")
        magic, schema_id = FRAME.unpack_from(payload)
        if magic != 0:
            raise DecodeError(f"Invalid magic byte {magic}")
        if schema_id not in self.by_id:
            # An unavailable registry is recoverable. A registered ID outside
            # this service's supported subject versions is a permanent error.
            response = self.http.get(f"/schemas/ids/{schema_id}")
            if response.status_code != 404:
                response.raise_for_status()
            raise DecodeError(f"Unsupported warehouse schema ID {schema_id}")
        version, writer = self.by_id[schema_id]
        buffer = io.BytesIO(payload[FRAME.size:])
        try:
            raw = schemaless_reader(buffer, writer)
            if buffer.read(1):
                raise ValueError("Trailing bytes")
        except (ValueError, EOFError, IndexError, OverflowError, TypeError) as error:
            raise DecodeError(f"Cannot decode Avro: {error}") from error
        return raw, schema_id, version
