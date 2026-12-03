CREATE KEYSPACE IF NOT EXISTS warehouse WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3};
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product_zone (
    product_id text, zone_id text, available_quantity int, reserved_quantity int,
    last_event_at bigint, PRIMARY KEY ((product_id), zone_id)
);
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_product (
    product_id text PRIMARY KEY, total_available int, total_reserved int
);
CREATE TABLE IF NOT EXISTS warehouse.inventory_by_zone (
    zone_id text, product_id text, available_quantity int, reserved_quantity int,
    last_event_at bigint, PRIMARY KEY ((zone_id), product_id)
);
CREATE TABLE IF NOT EXISTS warehouse.orders (
    order_id text PRIMARY KEY, status text, items text, last_event_at bigint
);
CREATE TABLE IF NOT EXISTS warehouse.processed_events (
    event_id text PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS warehouse.event_inflight (
    slot int PRIMARY KEY, event_id text, plan text, write_timestamp bigint
);
