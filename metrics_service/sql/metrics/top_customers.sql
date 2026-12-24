-- The customers who spent most while in each segment. The region is their latest one.
WITH spend AS (
    SELECT dc.segment, dc.customer_id,
           sum(fo.amount_cents) AS total_spent_cents,
           count(*) FILTER (WHERE fo.amount_cents >= 0) AS order_count
    FROM warehouse.fact_orders fo
    JOIN warehouse.dim_customer dc USING (customer_sk)
    WHERE fo.status <> 'cancelled'
    GROUP BY dc.segment, dc.customer_id
),
ranked AS (
    SELECT *,
           row_number() OVER (
               PARTITION BY segment ORDER BY total_spent_cents DESC, customer_id
           ) AS rank_in_segment
    FROM spend
)
SELECT r.segment, r.customer_id, latest.region, r.total_spent_cents, r.order_count, r.rank_in_segment
FROM ranked r
CROSS JOIN LATERAL (
    SELECT region FROM warehouse.dim_customer d
    WHERE d.customer_id = r.customer_id
    ORDER BY from_change_id DESC LIMIT 1
) latest
WHERE r.rank_in_segment <= :top_n
ORDER BY r.segment, r.rank_in_segment;
