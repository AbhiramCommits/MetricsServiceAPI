WITH tables (table_name, stage) AS (
    VALUES ('dim_customer', 'customers'), ('fact_orders', 'orders')
),
latest AS (
    SELECT DISTINCT ON (table_name) *
    FROM warehouse.etl_run_history
    ORDER BY table_name, started_at DESC
),
succeeded AS (
    SELECT table_name, max(finished_at) AS at
    FROM warehouse.etl_run_history
    WHERE status = 'success'
    GROUP BY table_name
)
SELECT t.table_name,
       coalesce(l.status, 'never ran') AS last_run_status,
       s.at AS last_success_at,
       round(extract(epoch FROM now() - s.at), 1)::float AS seconds_since_success,
       coalesce(l.rows_inserted, 0) AS rows_inserted,
       coalesce(l.rows_updated, 0) AS rows_updated,
       coalesce(l.rows_deleted, 0) AS rows_deleted,
       CASE t.stage
           WHEN 'customers' THEN (SELECT count(*) FROM staging.stg_customers
                                  WHERE change_id > coalesce(w.last_change_id, 0))
           ELSE (SELECT count(*) FROM staging.stg_orders
                 WHERE change_id > coalesce(w.last_change_id, 0))
       END AS waiting_changes
FROM tables t
LEFT JOIN latest l USING (table_name)
LEFT JOIN succeeded s USING (table_name)
LEFT JOIN warehouse.etl_watermark w USING (table_name)
ORDER BY t.table_name;
