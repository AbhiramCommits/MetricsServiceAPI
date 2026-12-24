"""Measures the pipeline with real orders and writes results/pipeline.json.

    history   replays two years of orders while the pipeline runs, then compares every
              customer version and every order with a plain Python reference
    volume    the same orders many times over, to fill the warehouse for the load test

Uses databases of its own, shop_bench and warehouse_bench.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import statistics
import time
from pathlib import Path

RESULTS = Path("results/pipeline.json")


async def recreate(url: str) -> None:
    import asyncpg

    server, name = url.replace("+asyncpg", "").rsplit("/", 1)
    conn = await asyncpg.connect(f"{server}/postgres")
    try:
        await conn.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
            " WHERE database = $1",
            name,
        )
        await conn.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')
        await conn.execute(f'CREATE DATABASE "{name}"')
    finally:
        await conn.close()


async def connect(url: str):
    import asyncpg

    return await asyncpg.connect(url.replace("+asyncpg", ""))


async def load() -> dict:
    from metrics_service.db import AsyncSessionLocal
    from metrics_service.etl.loader import run_all

    async with AsyncSessionLocal() as session:
        return await run_all(session)


async def history() -> dict:
    from metrics_service.config import settings
    from metrics_service.etl.capture import capture, snapshot
    from scripts import shop
    from scripts.reference import Reference, differences

    source = await connect(settings.SOURCE_DATABASE_URL)
    transactions = list(shop.operations())
    first = len(transactions) // 4
    for rows in transactions[:first]:
        await shop.write(source, rows)

    # Customers who changed before the snapshot have one version so far, not several.
    expected = Reference()
    for cid, region, segment in await source.fetch("SELECT * FROM customers"):
        expected.put_customer(cid, region, segment)
    for row in await source.fetch("SELECT * FROM orders"):
        expected.put_order(*row)
    copied = await snapshot()
    await load()

    done = asyncio.Event()

    async def shop_is_open() -> float:
        started = time.perf_counter()
        for rows in transactions[first:]:
            await shop.write(source, rows)
            for kind, *values in rows:
                put = (
                    expected.put_customer if kind == "customer" else expected.put_order
                )
                put(*values)
        done.set()
        return time.perf_counter() - started

    writing = asyncio.create_task(shop_is_open())
    seconds, changes = [], 0
    last = False
    while not last:
        last = done.is_set()
        started = time.perf_counter()
        counts = await capture()
        await load()
        seconds.append(time.perf_counter() - started)
        changes += counts["customers"] + counts["orders"]
    written_in = await writing
    warehouse = await connect(settings.DATABASE_URL)
    wrong = await differences(warehouse, expected)
    result = {
        "snapshot": copied,
        "orders_while_running": len(transactions) - first,
        "changes_captured": changes,
        "shop_seconds": round(written_in, 1),
        "loads": len(seconds),
        "load_seconds_median": round(statistics.median(seconds), 3),
        "load_seconds_max": round(max(seconds), 3),
        "customers": len(expected.versions),
        "customer_versions": sum(len(v) for v in expected.versions.values()),
        "orders": len(expected.orders),
        "differences": len(wrong),
        "examples": wrong[:5],
    }
    await source.close()
    await warehouse.close()
    return result


async def volume(copies: int) -> dict:
    from metrics_service.config import settings
    from metrics_service.etl.capture import capture, snapshot
    from scripts import shop

    source = await connect(settings.SOURCE_DATABASE_URL)
    await snapshot()
    await load()
    capture_seconds = load_seconds = 0.0
    changes = 0
    for copy in range(1, copies + 1):
        rows = [row for transaction in shop.operations(copy) for row in transaction]
        # One large transaction per copy: customers and orders in their original order.
        async with source.transaction():
            await source.execute(
                "CREATE TEMP TABLE new (n int, kind text, a text, b text, c text, d date,"
                " e bigint) ON COMMIT DROP"
            )
            await source.copy_records_to_table(
                "new",
                records=[
                    (n, "customer", r[1], r[2], r[3], None, None)
                    if r[0] == "customer"
                    else (n, "order", r[1], r[2], r[5], r[3], r[4])
                    for n, r in enumerate(rows)
                ],
            )
            await source.execute("""
                DO $$ DECLARE r record; BEGIN
                    FOR r IN SELECT * FROM new ORDER BY n LOOP
                        IF r.kind = 'customer' THEN
                            INSERT INTO customers VALUES (r.a, r.b, r.c)
                            ON CONFLICT (customer_id)
                            DO UPDATE SET region = r.b, segment = r.c;
                        ELSE
                            INSERT INTO orders VALUES (r.a, r.b, r.d, r.e, r.c);
                        END IF;
                    END LOOP;
                END $$
            """)
        started = time.perf_counter()
        await capture()
        captured = time.perf_counter()
        await load()
        capture_seconds += captured - started
        load_seconds += time.perf_counter() - captured
        changes += len(rows)
        print(f"copy {copy}: {time.perf_counter() - started:.1f} s", flush=True)
    warehouse = await connect(settings.DATABASE_URL)
    await warehouse.execute("VACUUM ANALYZE")
    totals = "SELECT count(*), sum(amount_cents)::bigint, sum(length(status)) FROM "
    result = {
        "copies": copies,
        "changes": changes,
        "capture_changes_per_second": round(changes / capture_seconds),
        "load_changes_per_second": round(changes / load_seconds),
        "orders": await warehouse.fetchval(
            "SELECT count(*) FROM warehouse.fact_orders"
        ),
        "customer_versions": await warehouse.fetchval(
            "SELECT count(*) FROM warehouse.dim_customer"
        ),
        "totals_match": tuple(await source.fetchrow(totals + "orders"))
        == tuple(await warehouse.fetchrow(totals + "warehouse.fact_orders")),
    }
    await source.close()
    await warehouse.close()
    return result


async def main(part: str, copies: int) -> None:
    from metrics_service.config import settings
    from scripts.apply_schema import main as apply_schemas

    await recreate(settings.SOURCE_DATABASE_URL)
    await recreate(settings.DATABASE_URL)
    await apply_schemas()
    result = await (history() if part == "history" else volume(copies))
    print(json.dumps(result, indent=2))
    RESULTS.parent.mkdir(exist_ok=True)
    everything = json.loads(RESULTS.read_text()) if RESULTS.exists() else {}
    everything[part] = result
    RESULTS.write_text(json.dumps(everything, indent=2) + "\n")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("part", choices=("history", "volume"))
    parser.add_argument("--copies", type=int, default=25)
    args = parser.parse_args()
    from metrics_service.config import settings

    # Before anything opens a connection.
    settings.SOURCE_DATABASE_URL += "_bench"
    settings.DATABASE_URL += "_bench"
    asyncio.run(main(args.part, args.copies))
