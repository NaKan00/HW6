# Warehouse events and Avro evolution

The shared subject is `warehouse-events-value`. Both versions use the record `warehouse.events.WarehouseEvent`. Initialization registers V1, sets subject compatibility to BACKWARD, checks V2 against version 1 and registers V2. IDs are assigned by Schema Registry. A Confluent frame stores magic byte 0, a big-endian four-byte schema ID, and the Avro payload. The WMS pins the registered writer version per endpoint. The consumer caches both schema IDs and decodes with the matching writer.

The immutable event identity is a UUID string. The event kind is an Avro enum, and `timestamp` is `timestamp-millis` in UTC. Each order item has `product_id`, `zone_id` and positive `quantity`. Nullable fields serve different event kinds. The shared application model validates the required fields described in the [event matrix](../README.md#warehouse-events). In particular, a valid Avro int such as -5 can still violate warehouse rules.

V1 has no `supplier_id` field. V2 adds `["null", "string"]` with a null default. A new Avro reader can read a V1 message and obtain null for the missing field. The consumer normalizes V1 to null explicitly, and persists the actual writer ID/version plus supplier in the audit and receipt state. V1 continues to be a registered writer after V2 is introduced.

To add a new compatible version, retain existing record and field identities, give added fields suitable defaults, and check compatibility in the registry before registration. Test that the newest reader can also decode every retained writer the consumer may replay. BACKWARD checks the previous version by default. Keep old writers enabled during rollout, deploy readers before producers use the new writer, and add a CQL migration before persisting any new field. Extend the writer-ID map and test genuine Kafka frames in the schema demo.

## Dead-letter records

DLQ messages are JSON. `original_event` contains all decoded writer fields, including nulls, or null for undecodable input. `original_payload_base64` preserves undecodable bytes when present. `error_reason`, `error_code`, `failed_at` and `kafka_metadata` identify the failure. `kafka_metadata` contains the source topic, partition and offset. `source_id` joins those three fields and is also the DLQ Kafka key. Examples include `VALIDATION_ERROR`, `DECODE_ERROR`, `EVENT_ID_REUSED`, `INSUFFICIENT_INVENTORY`, `UNKNOWN_ORDER` and `INVALID_ORDER_TRANSITION`. Reprocessing a source offset can produce a duplicate DLQ record with the same key.
