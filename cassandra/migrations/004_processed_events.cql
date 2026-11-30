CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id uuid PRIMARY KEY,
    fingerprint text,
    status text,
    outcome text,
    mutation_plan text,
    source_offset bigint
);

CREATE TABLE IF NOT EXISTS warehouse.event_history (
    event_id uuid PRIMARY KEY,
    event_type text,
    event_timestamp timestamp,
    outcome text,
    reason text,
    schema_id int,
    schema_version int,
    source_offset bigint
);

CREATE TABLE IF NOT EXISTS warehouse.receipts_by_product (
    product_id text,
    event_id uuid,
    zone_id text,
    quantity int,
    received_at timestamp,
    PRIMARY KEY (product_id, event_id)
);
