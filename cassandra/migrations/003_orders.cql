CREATE TYPE IF NOT EXISTS warehouse.order_item (
    product_id text,
    zone_id text,
    quantity int
);

CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id text PRIMARY KEY,
    status text,
    items list<frozen<order_item>>,
    created_at timestamp,
    completed_at timestamp
);
