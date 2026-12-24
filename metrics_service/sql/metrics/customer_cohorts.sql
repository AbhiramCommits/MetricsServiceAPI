-- Of the customers who first ordered in one month, how many ordered in each later month.
-- Counts customers, not customer versions.
WITH customer_months AS (
    SELECT DISTINCT dc.customer_id, date_trunc('month', fo.order_date)::date AS order_month
    FROM warehouse.fact_orders fo
    JOIN warehouse.dim_customer dc USING (customer_sk)
    WHERE fo.status <> 'cancelled' AND fo.amount_cents >= 0
),
with_cohort AS (
    SELECT order_month, min(order_month) OVER (PARTITION BY customer_id) AS cohort_month
    FROM customer_months
),
counted AS (
    SELECT cohort_month, order_month, count(*) AS active_customers
    FROM with_cohort
    GROUP BY cohort_month, order_month
)
SELECT cohort_month, order_month,
       first_value(active_customers) OVER w AS cohort_size,
       active_customers,
       round(100.0 * active_customers / first_value(active_customers) OVER w, 2) AS retention_rate_pct
FROM counted
WINDOW w AS (PARTITION BY cohort_month ORDER BY order_month)
ORDER BY cohort_month, order_month;
