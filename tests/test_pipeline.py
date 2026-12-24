"""Shop database -> log -> staging -> warehouse, against real PostgreSQL servers."""

from __future__ import annotations

import random
from datetime import date

import pytest

from metrics_service.db import AsyncSessionLocal
from metrics_service.etl import capture as capture_module
from metrics_service.etl import loader
from metrics_service.etl.capture import capture, snapshot
from metrics_service.etl.loader import run_all
from scripts.reference import Reference, differences


async def load() -> dict:
    async with AsyncSessionLocal() as session:
        return await run_all(session)


async def versions(warehouse, customer_id: str) -> list[tuple]:
    rows = await warehouse.fetch(
        "SELECT region, segment, is_current FROM warehouse.dim_customer"
        " WHERE customer_id = $1 ORDER BY from_change_id",
        customer_id,
    )
    return [tuple(row) for row in rows]


async def region_of(warehouse, order_id: str) -> str:
    return await warehouse.fetchval(
        "SELECT region FROM warehouse.fact_orders JOIN warehouse.dim_customer"
        " USING (customer_sk) WHERE order_id = $1",
        order_id,
    )


async def test_snapshot_then_nothing_new(loaded, warehouse):
    assert await warehouse.fetchval("SELECT count(*) FROM warehouse.fact_orders") == 7
    assert await warehouse.fetchval("SELECT count(*) FROM warehouse.dim_customer") == 3
    assert await capture() == {"transactions": 0, "customers": 0, "orders": 0}
    result = await load()
    assert all(result[t]["inserted"] == 0 for t in result)


async def test_two_changes_in_one_batch_give_two_versions(loaded, source, warehouse):
    await source.execute(
        "UPDATE customers SET region = 'West' WHERE customer_id = 'CUST_1'"
    )
    await source.execute(
        "UPDATE customers SET region = 'Central' WHERE customer_id = 'CUST_1'"
    )
    await capture()
    await load()
    assert await versions(warehouse, "CUST_1") == [
        ("North", "Enterprise", False),
        ("West", "Enterprise", False),
        ("Central", "Enterprise", True),
    ]


async def test_order_belongs_to_the_version_at_order_time(loaded, source, warehouse):
    insert = "INSERT INTO orders VALUES ($1, 'CUST_1', $2, 100, 'pending')"
    await source.execute(insert, "BEFORE", date(2024, 2, 1))
    await source.execute(
        "UPDATE customers SET region = 'West' WHERE customer_id = 'CUST_1'"
    )
    await source.execute(insert, "AFTER", date(2024, 2, 1))
    # A later change to the order must not move it to the customer's new region.
    await source.execute(
        "UPDATE orders SET status = 'completed' WHERE order_id IN ('BEFORE', 'ORD_1')"
    )
    await capture()
    await load()
    assert await region_of(warehouse, "BEFORE") == "North"
    assert await region_of(warehouse, "ORD_1") == "North"
    assert await region_of(warehouse, "AFTER") == "West"


async def test_order_of_a_customer_deleted_in_the_same_batch(loaded, source, warehouse):
    async with source.transaction():
        await source.execute("INSERT INTO customers VALUES ('GONE', 'West', 'SMB')")
        await source.execute(
            "INSERT INTO orders VALUES ('KEPT', 'GONE', '2024-02-01', 100, 'completed')"
        )
    await source.execute(
        "UPDATE orders SET customer_id = 'CUST_2' WHERE order_id = 'KEPT'"
    )
    await source.execute("DELETE FROM customers WHERE customer_id = 'GONE'")
    await capture()
    await load()
    assert await versions(warehouse, "GONE") == [("West", "SMB", False)]
    assert await region_of(warehouse, "KEPT") == "South"


async def test_rolled_back_changes_never_arrive(loaded, source):
    transaction = source.transaction()
    await transaction.start()
    await source.execute("DELETE FROM orders")
    await transaction.rollback()
    assert (await capture())["orders"] == 0


async def test_changed_key(loaded, source, warehouse):
    await source.execute("UPDATE orders SET order_id = 'NEW' WHERE order_id = 'ORD_1'")
    await capture()
    await load()
    ids = {
        r["order_id"]
        for r in await warehouse.fetch("SELECT order_id FROM warehouse.fact_orders")
    }
    assert "NEW" in ids and "ORD_1" not in ids


async def test_truncate_stops_the_capture(loaded, source):
    await source.execute("TRUNCATE orders")
    with pytest.raises(RuntimeError, match="truncated"):
        await capture()


async def test_discarded_log_stops_the_capture(loaded, source, warehouse):
    await warehouse.execute("UPDATE staging.cdc_position SET lsn = '0/1'")
    with pytest.raises(RuntimeError, match="new snapshot"):
        await capture()


async def test_two_databases_on_one_server(loaded, source, monkeypatch):
    """A snapshot for one shop must leave the other's place in the log alone."""
    slots = "SELECT count(*) FROM pg_replication_slots WHERE slot_name = $1"
    ours = capture_module.slot_name()
    monkeypatch.setattr(
        capture_module.settings, "SOURCE_DATABASE_URL", "postgresql://server/other"
    )
    assert capture_module.slot_name() != ours
    assert await source.fetchval(slots, ours) == 1


async def test_failed_load_changes_nothing(loaded, source, warehouse, monkeypatch):
    async def broken(*args):
        raise RuntimeError("stopped here")

    await source.execute("UPDATE customers SET region = 'West'")
    await capture()
    with monkeypatch.context() as patched:
        patched.setattr(loader, "set_watermark", broken)
        with pytest.raises(RuntimeError, match="stopped here"):
            await load()
    assert len(await versions(warehouse, "CUST_1")) == 1
    assert "failed" in await warehouse.fetchval(
        "SELECT status FROM warehouse.etl_run_history ORDER BY started_at DESC LIMIT 1"
    )
    await load()
    assert len(await versions(warehouse, "CUST_1")) == 2


async def random_transaction(rng: random.Random, source, expected: Reference) -> None:
    """One transaction of one to four random changes, applied to both sides."""
    regions, segments = ("North", "South", "West"), ("SMB", "Enterprise")
    async with source.transaction():
        for _ in range(rng.randint(1, 4)):
            cid, oid = f"C{rng.randrange(8)}", f"O{rng.randrange(25)}"
            kind = rng.random()
            if kind < 0.35:
                values = (cid, rng.choice(regions), rng.choice(segments))
                await source.execute(
                    "INSERT INTO customers VALUES ($1, $2, $3) ON CONFLICT (customer_id)"
                    " DO UPDATE SET region = $2, segment = $3",
                    *values,
                )
                expected.put_customer(*values)
            elif kind < 0.8 and cid in expected.customers:
                order = (
                    oid,
                    cid,
                    date(2024, 1, rng.randint(1, 28)),
                    rng.randint(-500, 9999),
                    rng.choice(("pending", "completed", "cancelled")),
                )
                await source.execute(
                    "INSERT INTO orders VALUES ($1, $2, $3, $4, $5) ON CONFLICT (order_id)"
                    " DO UPDATE SET customer_id = $2, order_date = $3, amount_cents = $4,"
                    " status = $5",
                    *order,
                )
                expected.put_order(*order)
            elif kind < 0.9 and oid in expected.orders:
                await source.execute("DELETE FROM orders WHERE order_id = $1", oid)
                expected.drop_order(oid)
            elif cid in expected.customers and all(
                o[0] != cid for o in expected.orders.values()
            ):
                await source.execute(
                    "DELETE FROM customers WHERE customer_id = $1", cid
                )
                expected.drop_customer(cid)


@pytest.mark.parametrize("seed", range(20))
async def test_random_changes_with_crashes(seed, source, warehouse, monkeypatch):
    """Whatever happens, in whatever batches, the warehouse matches the reference.

    A quarter of the captures die after the warehouse commit, before the source hears
    of it. The source then sends the same changes again.
    """
    rng = random.Random(seed)
    await source.execute("TRUNCATE customers, orders")
    expected = Reference()
    await snapshot()

    async def crash(*args):
        raise ConnectionError("died before confirming")

    crashes = 0
    for _ in range(25):
        for _ in range(rng.randint(0, 6)):
            await random_transaction(rng, source, expected)
        if rng.random() < 0.25:
            with monkeypatch.context() as patched:
                patched.setattr(capture_module, "confirm", crash)
                try:
                    await capture(max_changes=rng.choice((1, 5, 10_000)))
                except ConnectionError:
                    crashes += 1
        else:
            await capture(max_changes=rng.choice((1, 5, 10_000)))
        if rng.random() < 0.6:
            await load()
    await capture()
    await load()
    assert await differences(warehouse, expected) == []
    assert crashes > 0
