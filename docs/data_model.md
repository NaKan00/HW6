# Cassandra data model

The keyspace is `warehouse`, with NetworkTopologyStrategy and RF=3 in `datacenter1`. The schema is created by ordered [CQL migrations](../cassandra/migrations). Startup checks schema agreement. Initial table creation is idempotent. The supplier migration checks column existence so it can resume after just one of the two columns was added.

| Table | Partition key | Clustering key | Access path and trade-off |
| --- | --- | --- | --- |
| `products` | `product_id` | — | SKU by ID, created with the first applied stock mutation. |
| `zones` | `zone_id` | — | Zone capacity by ID. Three known zones are seeded at startup. |
| `inventory_by_product_zone` | `(product_id, zone_id)` | — | Exactly one stock position, used as input to mutations and timestamp checks. |
| `inventory_by_product` | `product_id` | `zone_id` | All zones for a SKU with static `total_available` and `total_reserved`. Totals are updated by the difference between old and new positions and written as absolute values. |
| `inventory_by_zone` | `zone_id` | `product_id` | All positions in a zone. The planner scans the zone partition to enforce shared physical capacity when a mutation increases its physical usage. |
| `orders` | `order_id` | — | Status, created and completed timestamps, and up to 12 ordered positions as a list of frozen `order_item` records. |
| `processed_events` | `event_id` (UUID) | — | Fingerprint, status, terminal outcome, original source offset and immutable mutation plan. No TTL. |
| `event_history` | `event_id` (UUID) | — | Audit outcome, reason, UTC event time, source offset, writer schema version and ID, and supplier. |
| `receipts_by_product` | `product_id` | `event_id` (UUID) | Receipts for a SKU or one receipt by SKU and event ID, including received time, zone, quantity and supplier. |

Each inventory projection stores ordinary integer quantities (`bigint`), `general_reserved`, and `last_event_timestamp`. General reserved is a subset of all reserved stock. The remainder belongs to open orders whose stored items identify each reservation. Completing an order consumes its own reservation. A generic release uses only the general pool.

Queries are driven by prepared access paths and use no joins or `ALLOW FILTERING`. Denormalization trades write amplification for direct reads and makes a BATCH appropriate for these few related state mutations. The project does not attempt to make arbitrarily large SKU or zone partitions efficient.
