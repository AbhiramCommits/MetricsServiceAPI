#!/usr/bin/env bash
# Runs the DAG in the Airflow container before and after some changes in the shop.
# Needs: docker compose --profile airflow up -d, with an empty shop.
set -euo pipefail

shop() { docker compose exec -T source psql -U postgres -v ON_ERROR_STOP=1 -q shop -c "$1"; }
airflow() { docker compose exec -T airflow airflow "$@"; }
expect() {
    local got
    got=$(docker compose exec -T warehouse psql -U postgres -At warehouse -c "$1")
    [ "$got" = "$2" ] || { echo "expected $2, got $got: $1"; exit 1; }
    echo "ok: $2"
}

for _ in $(seq 60); do
    airflow dags list 2>/dev/null | grep -q warehouse_incremental && break
    sleep 5
done
# Runs by hand only, so the schedule can't get in between.
airflow dags pause -y warehouse_incremental >/dev/null

shop "INSERT INTO customers VALUES ('A', 'North', 'new'), ('B', 'South', 'new');
      INSERT INTO orders VALUES ('1', 'A', '2024-01-01', 100, 'completed')"
airflow dags test warehouse_incremental >run1.log 2>&1 || { tail -50 run1.log; exit 1; }
expect "SELECT count(*) FROM warehouse.fact_orders" 1

shop "UPDATE customers SET region = 'West' WHERE customer_id = 'A';
      INSERT INTO orders VALUES ('2', 'A', '2024-01-02', 200, 'completed')"
airflow dags test warehouse_incremental >run2.log 2>&1 || { tail -50 run2.log; exit 1; }
expect "SELECT string_agg(order_id || region, ',' ORDER BY order_id)
        FROM warehouse.fact_orders JOIN warehouse.dim_customer USING (customer_sk)" "1North,2West"
rm run1.log run2.log
