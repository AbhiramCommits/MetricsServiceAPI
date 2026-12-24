-- Applies the last change after :watermark to each order. An order is linked to the
-- customer version that was valid when it was placed: when it first appeared, came back
-- after a delete, or moved to another customer. Other changes keep the link, so the
-- result does not depend on how the changes are split into loads.

-- step: work out the final state of each changed order
CREATE TEMP TABLE fact_orders_changes ON COMMIT DROP AS
WITH loaded AS (
    SELECT f.order_id, f.customer_sk, d.customer_id
    FROM warehouse.fact_orders f
    JOIN warehouse.dim_customer d USING (customer_sk)
),
changes AS (
    SELECT s.*,
           -- the order's customer just before this change, if the order existed then
           CASE WHEN lag(s.op) OVER w IS NULL THEN loaded.customer_id
                WHEN lag(s.op) OVER w <> 'D' THEN lag(s.customer_id) OVER w
           END AS customer_before,
           loaded.customer_sk AS loaded_sk,
           row_number() OVER (PARTITION BY s.order_id ORDER BY s.change_id DESC) AS newest
    FROM staging.stg_orders s
    LEFT JOIN loaded USING (order_id)
    WHERE s.change_id > :watermark AND s.change_id <= :upper
    WINDOW w AS (PARTITION BY s.order_id ORDER BY s.change_id)
),
placed AS (
    SELECT *,
           max(change_id) FILTER (WHERE op <> 'D' AND customer_before IS DISTINCT FROM customer_id)
               OVER (PARTITION BY order_id) AS placed_at
    FROM changes
)
SELECT p.order_id, p.op, p.order_date, p.amount_cents, p.status, p.committed_at,
       CASE WHEN p.placed_at IS NULL THEN p.loaded_sk ELSE d.customer_sk END AS customer_sk,
       p.loaded_sk IS NOT NULL AS known
FROM placed p
LEFT JOIN warehouse.dim_customer d
       ON d.customer_id = p.customer_id
      AND d.from_change_id <= p.placed_at
      AND (d.to_change_id IS NULL OR d.to_change_id > p.placed_at)
WHERE p.newest = 1;

-- step: remove deleted orders
DELETE FROM warehouse.fact_orders f
USING fact_orders_changes c
WHERE f.order_id = c.order_id AND c.op = 'D';

-- step: insert or update the others. An order without a customer fails the load.
INSERT INTO warehouse.fact_orders
    (order_id, customer_sk, order_date, amount_cents, status, updated_at)
SELECT order_id, customer_sk, order_date, amount_cents, status, committed_at
FROM fact_orders_changes
WHERE op <> 'D'
ON CONFLICT (order_id) DO UPDATE
SET customer_sk = EXCLUDED.customer_sk,
    order_date = EXCLUDED.order_date,
    amount_cents = EXCLUDED.amount_cents,
    status = EXCLUDED.status,
    updated_at = EXCLUDED.updated_at;

-- step: count
SELECT count(*) FILTER (WHERE op <> 'D' AND NOT known) AS inserted,
       count(*) FILTER (WHERE op <> 'D' AND known) AS updated,
       count(*) FILTER (WHERE op = 'D' AND known) AS deleted
FROM fact_orders_changes;
