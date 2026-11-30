# Consistency and recovery

## Replication and the writer

With RF=3, Cassandra stores three replicas per key. ONE requires one response and may observe older data. QUORUM requires two responses, so a read quorum intersects a successful write quorum. ALL requires three responses. One stopped replica leaves enough for QUORUM. Two stopped replicas leave only ONE available. QUORUM alone cannot make a read-modify-write cycle serializable or prevent lost updates from concurrent writers.

The Compose stack deploys one writer and creates one Kafka event partition with a stable warehouse key. This covers all zones, SKU totals and orders in that warehouse. Do not run a second writer, change the event topic's partition count or write these Cassandra rows outside this protocol. To scale by warehouse, isolate each warehouse's keys and partitions, and define coordination for cross-warehouse moves or orders.

## State mutation protocol

1. Decode and validate the Avro record. With a valid event ID, read its journal at QUORUM and compare the SHA-256 fingerprint of the canonical event content. Omitted V1 supplier and explicit V2 null normalize to the same value for a valid event. A different payload with an owned ID goes to DLQ.
2. For a new event, check every affected inventory key and order timestamp before planning updates. Write an immutable PENDING plan at QUORUM with absolute target values. Existing PENDING records reuse the original plan. Existing COMPLETED records are duplicates.
3. Submit one Cassandra LOGGED BATCH at QUORUM containing the three projections, static totals, product registration, and any order, event-history or receipt rows. A stale or business-rejected event writes only its audit. All stock validation completes before persistence.
4. For a permanent rejection, require an acknowledged DLQ publication. Write COMPLETED at QUORUM for journaled outcomes. Synchronously commit source offset + 1 only after the outcome is resolved. For binary corruptions or invalid UUIDs, the acknowledged DLQ publication is the source record's terminal evidence.

A logged batch uses the Cassandra batchlog so accepted mutations can eventually complete together. Cross-partition batches do not provide read isolation, arbitrary rollback, or atomic visibility across tables. An order batch covers up to 12 positions, with three projection rows per distinct position, up to two product mutations per distinct SKU, an order row and audit. The demo does not use Cassandra counters. Absolute integer assignments can be replayed safely. Replaying a counter increment would apply the increment again.

The plan records Cassandra cell write timestamps in microseconds as `1700000000000000 + original Kafka offset`. All batch statements explicitly use that timestamp. Retrying an old plan cannot overwrite newer state cells, and replay after a partially applied or acknowledged batch writes the same values. The journal uses normal driver timestamps, with PENDING fields written before the later COMPLETED status. The supported topology keeps source offsets monotonically increasing in the same partition. Never recreate Kafka's topic independently of persisted Cassandra projections or reset the writer to a different offset source. Keep the volumes together for backups and resets.

The worker retries transient errors five times with bounded waits. On exhaustion it exits for Compose to restart it at the last Kafka commit. A Cassandra write timeout is ambiguous; the worker retries from the journal instead of sending it to DLQ. A crash after the batch but before completion replays the batch. A crash after completion but before offset commit recognizes the duplicate. A crash after DLQ acknowledgement but before journal completion or source commit may duplicate DLQ messages, which are keyed by `topic:partition:offset`.

## Time and ordering

Event time is UTC at millisecond precision. For moves and orders, every affected inventory key is checked. Order changes also check the order's latest timestamp. If any stored timestamp is newer, the entire event is ignored, including updates to other positions. Equal timestamps are processed in Kafka order. Deduplication runs before ordering. Product and zone aggregates are derived from position changes and have no independent event-time clock.

Ignoring late deltas keeps current state stable for the assignment, but it can omit a legitimate past receipt or movement. Production systems can use sequencing, reconciliation or replay of a historical event model.
