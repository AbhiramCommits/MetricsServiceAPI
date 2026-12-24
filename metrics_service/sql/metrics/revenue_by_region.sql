-- Net revenue by the region the customer had when they ordered.
SELECT dc.region,
       count(*) FILTER (WHERE fo.amount_cents >= 0) AS order_count,
       sum(fo.amount_cents) AS total_revenue_cents,
       coalesce(round(100 * sum(fo.amount_cents) / nullif(sum(sum(fo.amount_cents)) OVER (), 0), 2), 0)
           AS share_of_total_pct,
       rank() OVER (ORDER BY sum(fo.amount_cents) DESC) AS revenue_rank
FROM warehouse.fact_orders fo
JOIN warehouse.dim_customer dc USING (customer_sk)
WHERE fo.status <> 'cancelled'
GROUP BY dc.region
ORDER BY revenue_rank, dc.region;
