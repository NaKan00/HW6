# HW6 · Smart Warehouse

A WMS publishes warehouse events to Kafka. A stateful consumer validates stock and order operations, persists stock and its query projections in a three-node Cassandra cluster, and commits the Kafka offset when the outcome is durable. Prometheus and Grafana report application and backlog metrics.

```text
Client ──HTTP──> WMS ──Avro──> warehouse-events ──> State consumer ──QUORUM──> Cassandra × 3
                  │                                     │
                  └──────── Schema Registry ───────────┘──JSON──> warehouse-events-dlq
                                                        │
Kafka offsets ──> independent lag exporter ──> Prometheus <── consumer /metrics
                                                   │
                                                Grafana
```

## Start on Windows PowerShell

Install Docker Desktop with the Compose plugin and Linux containers, and Python 3.12 for the demo runner. The runner uses only the standard library. Allow approximately 4 CPUs and 8 GB of Docker Desktop memory for the stack. See [verification](docs/verification.md) for the tested environment and measured usage.

Run this from the repository root in the first terminal.

```powershell
docker compose up --build
```

Once the applications are healthy, open a second terminal.

```powershell
docker compose ps -a
py scripts/demo.py --full
```

The Kafka, schema and Cassandra initialization jobs normally exit with code 0. A cold start can take several minutes while Cassandra nodes join one at a time. `docker compose down` stops the stack and retains state. Only use `docker compose down -v` for an intentional reset of **both** Kafka offsets and warehouse state. The failover tests stop and restore project containers and should run against a dedicated demo instance.

| Service | Address | Purpose |
| --- | --- | --- |
| WMS | http://localhost:8000/docs | HTTP publication, health and demo generator |
| Consumer | http://localhost:8001/health and http://localhost:8001/metrics | State worker health and metrics |
| Schema Registry | http://localhost:8081 | Avro writer schemas and compatibility |
| Prometheus | http://localhost:9090 | Targets, queries and alert states |
| Grafana | http://localhost:3000/d/warehouse-overview | Provisioned dashboard, local login `admin` / `admin` |
| Kafka | `kafka:29092` inside Compose | KRaft broker |
| Cassandra | `cassandra-1`, `cassandra-2`, `cassandra-3` on internal port 9042 | One DC, `datacenter1` |
| Lag exporter | `lag-exporter:9800` inside Compose | Read-only group offset polling |
| Init jobs | `kafka-init`, `schema-init`, `cassandra-init` | Topics, Avro registration, CQL and zone seeds |

The stack uses Python 3.12.10, FastAPI 0.115.11, confluent-kafka 2.8.2, fastavro 1.10.0, Confluent Kafka and Schema Registry 7.7.1, Cassandra 4.1.8, Cassandra driver 3.29.2, Prometheus 2.55.1, Grafana 11.4.0 and pytest 8.3.5. Kafka and each Cassandra node have persistent volumes. If the Compose subnet conflicts with an existing network, set `WAREHOUSE_NETWORK_PREFIX` to a free three-octet IPv4 prefix **before first startup**.

## Publish and inspect

```powershell
$body = @{
  event_type = "PRODUCT_RECEIVED"
  product_id = "SKU-101"
  zone_id = "ZONE-A"
  quantity = 100
  supplier_id = "SUP-001"
} | ConvertTo-Json
Invoke-RestMethod -Method Post -Uri http://localhost:8000/events -ContentType application/json -Body $body
```

`POST /events` and `/events/v2` use Avro V2. `POST /events/v1` uses the independently registered V1 schema. `POST /generator/demo` publishes a short lifecycle for a unique SKU. HTTP 202 confirms Kafka acknowledged publication with `acks=all` and producer idempotence. Processing completes asynchronously. Supply and reuse both the timestamp and event ID with the identical payload when retrying an ambiguous request. WMS generates them if omitted on the first request.

```powershell
docker compose exec cassandra-1 nodetool status
docker compose exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-101' AND zone_id='ZONE-A';"
docker compose exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-101';"
docker compose exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A';"
$orderId = "YOUR-ORDER-ID"
$eventId = "00000000-0000-0000-0000-000000000000" # Replace with the UUID returned by WMS
docker compose exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.orders WHERE order_id='$orderId';"
docker compose exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.processed_events WHERE event_id=$eventId;"
docker compose exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.event_history WHERE event_id=$eventId;"
docker compose exec cassandra-1 cqlsh -e "CONSISTENCY QUORUM; SELECT * FROM warehouse.receipts_by_product WHERE product_id='SKU-101' AND event_id=$eventId;"
docker compose exec kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic 'warehouse-events.*'
Invoke-RestMethod http://localhost:8081/subjects/warehouse-events-value/versions
Invoke-RestMethod http://localhost:8081/subjects/warehouse-events-value/versions/1
Invoke-RestMethod http://localhost:8081/subjects/warehouse-events-value/versions/2
Invoke-RestMethod http://localhost:8081/config/warehouse-events-value
```

## Warehouse events

| Type | Required business fields | Result |
| --- | --- | --- |
| `PRODUCT_RECEIVED` | `product_id, zone_id, quantity` | Add available stock. V2 accepts optional `supplier_id`. |
| `PRODUCT_SHIPPED` | `product_id, zone_id, quantity` | Subtract available stock. |
| `PRODUCT_MOVED` | `product_id, from_zone_id, to_zone_id, quantity` | Transfer available stock between different zones. |
| `PRODUCT_RESERVED` | `product_id, zone_id, quantity` | Transfer available to general reserved stock. |
| `PRODUCT_RELEASED` | `product_id, zone_id, quantity` | Return stock from general reservations only. |
| `INVENTORY_COUNTED` | `product_id, zone_id, counted_quantity` | Set available stock to the given nonnegative value and preserve reserved stock. |
| `ORDER_CREATED` | `order_id, items` | Validate every position and then reserve available stock for the order. |
| `ORDER_COMPLETED` | `order_id` | Consume that order's reservations and mark it completed without another available-stock deduction. |

The first applied stock mutation registers a SKU. Only the preconfigured zones `ZONE-A`, `ZONE-B` and `ZONE-C` are accepted, each with physical capacity 1,000,000 units shared across SKUs. Physical stock is available plus reserved. Orders accept up to 12 positions and accumulate repeated SKU/zone positions for stock validation. [Event schema and evolution](docs/event_schema.md) explains the wire format, V1 and V2.

## Persistence and delivery

`warehouse-events` has one partition keyed by `warehouse-1`. Exactly one consumer worker is deployed in the group `warehouse-state-consumer`. This serializes read-modify-write operations for multi-SKU orders, moves and shared aggregates. The worker resolves each offset before polling the next and synchronously commits `offset + 1` after durable application, confirmed duplicate or stale audit, or acknowledged DLQ publication. Delivery is **at least once**, with idempotent inventory mutations.

The Cassandra keyspace `warehouse` uses NetworkTopologyStrategy with `datacenter1: 3`. The consumer reads and writes at QUORUM, requiring two replicas. The three inventory tables answer independent product-and-zone, product, and zone lookups. Product totals are static fields on `inventory_by_product`, updated in the same LOGGED BATCH as inventory, order and audit mutations. See [data model and CQL keys](docs/data_model.md) and [consistency and recovery](docs/consistency.md) for the immutable mutation journal, batch guarantees, timestamp rules and replay constraints.

Stale events are audited and ignored as a whole if any touched inventory row or order has a newer UTC event timestamp. Equal timestamps apply in source offset order. Permanent invalid records go to `warehouse-events-dlq` with the original Avro fields or base64 bytes, error code, reason, failure time and Kafka location. Retryable dependency failures leave the source offset unresolved so it can be retried. See [architecture and monitoring](docs/architecture.md) for alert queries and trade-offs.

## Demonstrate and test

```powershell
py scripts/demo.py                         # Six functional scenarios, including the idempotency crash checks
py scripts/demo.py --full                  # All eight scenarios
py scripts/warehouse_demo.py
py scripts/idempotency_demo.py
py scripts/consistency_demo.py
py scripts/out_of_order_demo.py
py scripts/dlq_demo.py
py scripts/cassandra_failover_demo.py
py scripts/monitoring_demo.py
py scripts/schema_evolution_demo.py
docker compose exec -T consumer-service python -m pytest -q
docker compose exec -T wms-service python -m pytest -q
```

Functions poll Kafka commits and query actual Cassandra, Kafka, Schema Registry and monitoring endpoints before printing PASS. Product, order and event IDs are unique per run. The local Compose demo enables the negative-quantity publisher and one-shot consumer crash hooks. Set `ENABLE_WAREHOUSE_DEMOS=0` to disable them when running without the demos. [Verification](docs/verification.md) records which checks ran and their results.

## Limits

- A single Kafka broker and one active writer keep the demo small and limit throughput and broker resilience. A larger deployment could partition by independent warehouse and coordinate operations spanning warehouses.
- Keep ordered Kafka history, offsets and Cassandra state together. Offset-derived Cassandra write timestamps require one event partition and one sequential writer. Direct database edits to consumer-owned tables can interfere with replay.
- Cassandra batches provide eventual completion of mutations across partitions. Readers can observe intermediate cross-partition state while a batch is running. This design is not a distributed exactly-once or SQL-serializable transaction.
- Ignoring late deltas can omit a legitimate operation. Production workflows may use entity sequences, reconciliation or rebuilds from history.
- Journal rows have no TTL. The demo bounds order sizes but retains inventory, receipts and journal history. The zone capacity read scans the zone partition. Large warehouses need explicit retention and partition sizing.
