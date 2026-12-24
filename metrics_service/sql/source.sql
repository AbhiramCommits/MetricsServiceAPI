-- The shop's own database. Nothing in it knows about the warehouse.
CREATE TABLE IF NOT EXISTS customers (
    customer_id TEXT PRIMARY KEY,
    region TEXT NOT NULL,
    segment TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL REFERENCES customers (customer_id),
    order_date DATE NOT NULL,
    amount_cents BIGINT NOT NULL,
    status TEXT NOT NULL
);
