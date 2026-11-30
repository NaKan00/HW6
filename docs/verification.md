# Verification

## Test setup

The stack was tested with Linux/amd64, Docker Engine 29.9.2 and Docker Compose 2.40.3. The Compose host reported 5 CPUs. Host demo scripts used Python 3.12.14 and the service containers used Python 3.12.10. Windows PowerShell and Docker Desktop were not available for execution. A steady-state process RSS snapshot across the ten long-running services was approximately 3.5 GiB. The README recommends 8 GB and four CPUs to leave headroom for builds, JVM overhead and Docker Desktop.

```text
docker compose up --build -d --wait --wait-timeout 350
docker compose exec -T kafka kafka-topics --bootstrap-server kafka:29092 --describe --topic 'warehouse-events.*'
docker compose exec -T cassandra-1 nodetool status
docker compose exec -T wms-service python -m pytest -q
docker compose exec -T consumer-service python -m pytest -q
python scripts/demo.py --full
```

The clean Compose run created a new network and four empty Kafka/Cassandra volumes. All ten long-running services became healthy and the three initialization jobs exited 0. All three Cassandra nodes showed UN in `datacenter1`, and CQL confirmed NetworkTopologyStrategy with RF=3. Both Kafka topics have one partition, replication factor 1 and an elected leader. The independent exporter reported lag 0 on an empty topic before the consumer started. Schema Registry reported versions 1 and 2 with BACKWARD compatibility. The test registry assigned schema IDs 1 and 2. The IDs are discovered at runtime and can differ on another registry. Prometheus config validation found three valid alert rules. The Grafana datasource proxy successfully returned the independent lag series.

Both service containers reported 34 passed with no failures or skips. The unit suite exercises all eight handlers, validation, nonnegative and owned reservations, repeated order positions, stale and equal timestamps, absolute replay after three crash boundaries, fingerprint conflicts, batch composition, synchronous offset commits, DLQ acknowledgement ordering, transient failures, health dependencies and both Avro writers. Pytest emitted one dependency deprecation warning from Starlette's test client.

## E2E scenarios

| Scenario | Observed result |
| --- | --- |
| Warehouse lifecycle | All eight handlers applied, including a two-SKU order, a generic release, and a zero count that preserved reserved stock. |
| Idempotency | An identical event left quantity at 50. Changed data with the same UUID went to DLQ. Docker restarted the worker after failures before the batch, after the batch, and after journal completion before committing. In each case the original offset resolved and the quantity remained 50 after another delivery. |
| Denormalized tables | All three projections matched after receipt, movement and multi-position order. Static product totals matched the position totals. |
| Out of order | The sequence (100, 80, 80) ended with a durable stale audit and the preceding stock timestamp preserved. |
| Dead letter queue | An Avro-valid negative shipment retained its full event and Kafka metadata in DLQ. An unfulfillable multi-position order mutated no positions. A later valid shipment applied. |
| Cassandra failover | With one node stopped, a shipment reduced 200 to 150. ONE and QUORUM returned 150 and ALL reported 2 of 3 replicas alive. The node rejoined and all three replicas could read 150. With two nodes stopped, QUORUM was unavailable and consumer health returned 503. A Kafka record stayed uncommitted and outside the DLQ while quorum was absent, then applied after both nodes rejoined. |
| Monitoring and lag | Consumer health, required metrics, applied-event counter growth, Prometheus samples and all seven Grafana panel queries passed. With the consumer stopped, the independent exporter reported lag 15 and the Prometheus API returned HighConsumerLag and ConsumerDown in firing state. After restart all 25 test receipts were present, lag returned to 0, and the API returned no active alerts. |
| Schema evolution | Kafka frames carried real writer IDs 1, 2, 1 in that order after both versions were registered. Cassandra held quantities 10, 30 and 60 and event-history and receipt supplier values null, SUP-001 and null. |

## Rubric audit

| Point | Implementation and executed evidence |
| --- | --- |
| 1 | The serial Kafka worker disables automatic commit and offset store. The suite checks synchronous next-offset commits and crash recovery. Lifecycle and crash runs produced terminal logs with ID, type, partition, offset and duration. |
| 2 | The CQL migrations define all three lookup shapes as native primary keys. The consistency scenario compared rows and static aggregates after each mutation. |
| 3 | The warehouse lifecycle and unit tests covered all eight event types, two-SKU orders and persistent inventory. |
| 4 | The immutable journal, explicit batch timestamps, payload conflict check and real three-stage crash exercise verified idempotent processing. |
| 5 | Unit tests checked a QUORUM LOGGED BATCH with all three inventory projections, aggregate update and audit. Live consistency and crash runs checked the resulting data. |
| 6 | Unit tests covered equal timestamps and stale moves. Cassandra returned stock 80 after the late event with a durable stale audit. |
| 7 | The DLQ tests checked acknowledgement ordering and binary preservation. The live DLQ contained the rejected Avro event and source metadata, and the next valid event applied. |
| 8 | Three Cassandra nodes joined the same datacenter. Real node stops verified ONE, QUORUM and ALL behavior and state recovery. |
| 9 | Both Prometheus scrape targets were observed, the Grafana dashboard queried the provisioned datasource, and the lag alert fired and resolved in the Prometheus API. |
| 10 | The live subject configured BACKWARD and exposed versions 1 and 2. The schema demo verified their registered IDs in Kafka frames and supplier persistence in Cassandra. |

The unified full demo exited 0 with eight PASS results. A subsequent run verified duplicate detection again with new IDs, reran the Cassandra migration and schema initialization successfully, and verified the WMS generator ended at available 60 and reserved 30.
