CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS warehouse;

-- Changes read from the source database's log, in commit order. Only one process
-- writes here at a time, so change_id grows in that order too and is a safe cursor.
CREATE SEQUENCE IF NOT EXISTS staging.change_id;

CREATE TABLE IF NOT EXISTS staging.stg_customers (
    change_id BIGINT PRIMARY KEY DEFAULT nextval('staging.change_id'),
    op CHAR(1) NOT NULL CHECK (op IN ('I', 'U', 'D')),
    committed_at TIMESTAMPTZ NOT NULL,
    customer_id TEXT NOT NULL,
    region TEXT,
    segment TEXT
);

-- A delete carries only the key.
CREATE TABLE IF NOT EXISTS staging.stg_orders (
    change_id BIGINT PRIMARY KEY DEFAULT nextval('staging.change_id'),
    op CHAR(1) NOT NULL CHECK (op IN ('I', 'U', 'D')),
    committed_at TIMESTAMPTZ NOT NULL,
    order_id TEXT NOT NULL,
    customer_id TEXT,
    order_date DATE,
    amount_cents BIGINT,
    status TEXT
);

-- How far each replication slot has been copied into staging. Written in the same
-- transaction as the changes, so a crash can neither lose nor repeat any.
CREATE TABLE IF NOT EXISTS staging.cdc_position (
    slot_name TEXT PRIMARY KEY,
    lsn PG_LSN NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- One row per version of a customer (SCD type 2), valid from one change up to another.
CREATE TABLE IF NOT EXISTS warehouse.dim_customer (
    customer_sk BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id TEXT NOT NULL,
    region TEXT,
    segment TEXT,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ,
    from_change_id BIGINT NOT NULL,
    to_change_id BIGINT,
    is_current BOOLEAN GENERATED ALWAYS AS (to_change_id IS NULL) STORED
);
CREATE UNIQUE INDEX IF NOT EXISTS dim_customer_version
    ON warehouse.dim_customer (customer_id, from_change_id);
CREATE UNIQUE INDEX IF NOT EXISTS dim_customer_one_current
    ON warehouse.dim_customer (customer_id) WHERE to_change_id IS NULL;

CREATE TABLE IF NOT EXISTS warehouse.fact_orders (
    order_id TEXT PRIMARY KEY,
    customer_sk BIGINT NOT NULL REFERENCES warehouse.dim_customer (customer_sk),
    order_date DATE NOT NULL,
    amount_cents BIGINT NOT NULL,
    status TEXT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS fact_orders_date ON warehouse.fact_orders (order_date);
CREATE INDEX IF NOT EXISTS fact_orders_customer ON warehouse.fact_orders (customer_sk);

CREATE TABLE IF NOT EXISTS warehouse.etl_watermark (
    table_name TEXT PRIMARY KEY,
    last_change_id BIGINT NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS warehouse.etl_run_history (
    run_id TEXT PRIMARY KEY,
    table_name TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    finished_at TIMESTAMPTZ,
    status TEXT NOT NULL,
    rows_inserted INT NOT NULL DEFAULT 0,
    rows_updated INT NOT NULL DEFAULT 0,
    rows_deleted INT NOT NULL DEFAULT 0,
    watermark_before BIGINT,
    watermark_after BIGINT,
    error_message TEXT
);
CREATE INDEX IF NOT EXISTS etl_run_history_latest
    ON warehouse.etl_run_history (table_name, started_at DESC);
