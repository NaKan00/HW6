# Architecture and monitoring

WMS accepts HTTP requests and publishes acknowledged Avro records to `warehouse-events`. The consumer group `warehouse-state-consumer` maintains Cassandra and sends permanent failures to `warehouse-events-dlq`. Kafka retains source events and committed offsets independently from Cassandra. There is no cross-system transaction, so the design uses at-least-once delivery and an immutable plan to recover idempotently.

Cassandra was selected to practice replicated availability, tunable consistency and query-driven denormalization for warehouse access paths. PostgreSQL would give this small workload a straightforward relational transaction across inventory and orders. Using Cassandra makes the consistency and recovery protocol explicit and tests how state processing behaves when a storage replica is unavailable.

Consumer `/health` checks the worker thread, Kafka topic leader metadata, and Cassandra at QUORUM. It returns HTTP 503 on dependency error. Prometheus scrapes the consumer and a separate Kafka lag exporter every 5 seconds. The exporter uses the Kafka Admin API without joining the group or writing offsets. Its lag gauge is latest offset minus committed offset, using the earliest retained offset if the group has no commit. Therefore it works when the consumer is stopped. While both targets expose lag, dashboard lag and alert queries select only `job="warehouse-lag-exporter"`.

| Metric | Type | Labels |
| --- | --- | --- |
| `consumer_lag` | Gauge | `topic, partition` |
| `events_processed_total` | Counter | `event_type` |
| `event_processing_duration_seconds` | Histogram | — |
| `cassandra_write_errors_total` | Counter | — |
| `duplicate_events_total`, `stale_events_total`, `dlq_events_total` | Counter | — |
| `consumer_processing_errors_total` | Counter | — |

Application counters reset on process restart. For example, a crash after a durable mutation can be counted as a duplicate on replay. Cassandra event history records the durable outcome.

Grafana automatically provisions a datasource and the Warehouse Overview dashboard. Panels show lag by partition, throughput, Cassandra write errors, p95 latency, DLQ rate, duplicate and stale events, and consumer scrape availability. Prometheus evaluates the following alerts every 5 seconds.

- `HighConsumerLag` fires above 10 queued records for 15 seconds on the independent series.
- `ConsumerDown` fires after 15 seconds of failed consumer scrapes.
- `CassandraWriteErrors` fires when the consumer counter increases over the last minute.

The runnable monitoring demo verifies panel expressions through Grafana's datasource proxy and checks the actual lag alert through the Prometheus HTTP API.
