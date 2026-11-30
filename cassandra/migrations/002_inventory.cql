CREATE TABLE IF NOT EXISTS warehouse.products (
    product_id text PRIMARY KEY
);

CREATE TABLE IF NOT EXISTS warehouse.zones (
    zone_id text PRIMARY KEY,
    capacity bigint
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    general_reserved bigint,
    last_event_timestamp timestamp,
    PRIMARY KEY ((product_id, zone_id))
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text,
    zone_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    general_reserved bigint,
    last_event_timestamp timestamp,
    total_available bigint static,
    total_reserved bigint static,
    PRIMARY KEY (product_id, zone_id)
);

CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text,
    product_id text,
    available_quantity bigint,
    reserved_quantity bigint,
    general_reserved bigint,
    last_event_timestamp timestamp,
    PRIMARY KEY (zone_id, product_id)
);
