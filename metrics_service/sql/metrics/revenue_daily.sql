-- Net revenue per day. Credit notes count as negative revenue, not as orders.
WITH days AS (
    SELECT order_date,
           count(*) FILTER (WHERE amount_cents >= 0) AS order_count,
           sum(amount_cents) AS total_revenue_cents
    FROM warehouse.fact_orders
    WHERE status <> 'cancelled'
    GROUP BY order_date
),
-- Averaged before the date filter, so the first days of the range have their full window.
-- Days without orders count as zero.
averaged AS (
    SELECT *,
           sum(total_revenue_cents) OVER (
               ORDER BY order_date RANGE BETWEEN '6 days' PRECEDING AND CURRENT ROW
           ) / least(7, order_date - min(order_date) OVER () + 1) AS moving_avg_revenue_7d
    FROM days
)
SELECT order_date, order_count, total_revenue_cents, moving_avg_revenue_7d
FROM averaged
WHERE (CAST(:start_date AS DATE) IS NULL OR order_date >= CAST(:start_date AS DATE))
  AND (CAST(:end_date AS DATE) IS NULL OR order_date <= CAST(:end_date AS DATE))
ORDER BY order_date DESC
LIMIT :limit;
