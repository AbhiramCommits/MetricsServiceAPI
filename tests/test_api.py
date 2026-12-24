from __future__ import annotations

import asyncio
from datetime import date

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from metrics_service.api import routes_health
from metrics_service.api.routes_metrics import cache
from metrics_service.db import AsyncSessionLocal
from metrics_service.etl.capture import capture
from metrics_service.etl.loader import run_all
from metrics_service.main import app
from scripts.check_health import problems


@pytest_asyncio.fixture
async def client(loaded):
    cache.invalidate()
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://test"
    ) as c:
        yield c


async def get(client: AsyncClient, path: str) -> list[dict]:
    response = await client.get(path)
    assert response.status_code == 200, response.text
    return response.json()


async def refresh() -> None:
    await capture()
    async with AsyncSessionLocal() as session:
        await run_all(session)
    cache.invalidate()


async def test_daily_revenue_averages_calendar_days(client):
    rows = await get(client, "/metrics/revenue/daily")
    got = {r["order_date"]: (r["order_count"], r["total_revenue_cents"]) for r in rows}
    assert got == {
        "2024-01-15": (1, 25000),
        "2024-01-09": (1, 15000),
        "2024-01-02": (2, 23000),
        "2024-01-01": (3, 22000),
    }
    average = {r["order_date"]: r["moving_avg_revenue_7d"] for r in rows}
    assert average["2024-01-01"] == 22000
    assert average["2024-01-02"] == 22500
    # 3 to 9 January: only the 9th had orders. 9 to 15 January: the 9th and the 15th.
    assert average["2024-01-09"] == pytest.approx(15000 / 7)
    assert average["2024-01-15"] == pytest.approx(40000 / 7)


async def test_date_filter_does_not_change_the_average(client):
    everything = await get(client, "/metrics/revenue/daily")
    some = await get(
        client, "/metrics/revenue/daily?start_date=2024-01-02&end_date=2024-01-09"
    )
    assert some == everything[1:3]


async def test_cancelled_orders_and_credit_notes(client, source):
    await source.execute(
        "UPDATE orders SET status = 'cancelled' WHERE order_id = 'ORD_7'"
    )
    await source.execute(
        "INSERT INTO orders VALUES ('BACK', 'CUST_2', '2024-01-09', -4000, 'returned')"
    )
    await refresh()
    rows = await get(client, "/metrics/revenue/daily")
    assert (rows[0]["order_date"], rows[0]["total_revenue_cents"]) == (
        "2024-01-09",
        11000,
    )
    assert rows[0]["order_count"] == 1


async def test_region_is_the_one_at_order_time(client, source):
    await source.execute(
        "UPDATE customers SET region = 'West' WHERE customer_id = 'CUST_1'"
    )
    await source.execute(
        "INSERT INTO orders VALUES ('ORD_8', 'CUST_1', $1, 15000, 'completed')",
        date(2024, 2, 3),
    )
    await refresh()
    rows = await get(client, "/metrics/revenue/by-region")
    assert [
        (r["region"], r["total_revenue_cents"], r["share_of_total_pct"]) for r in rows
    ] == [
        ("North", 55000, 55.0),
        ("South", 20000, 20.0),
        ("West", 15000, 15.0),
        ("East", 10000, 10.0),
    ]


async def test_a_changed_customer_is_still_one_customer(client, source):
    await source.execute(
        "UPDATE customers SET region = 'West' WHERE customer_id = 'CUST_1'"
    )
    await source.execute(
        "INSERT INTO orders VALUES ('ORD_8', 'CUST_1', $1, 5000, 'completed')",
        date(2024, 2, 3),
    )
    await refresh()
    cohorts = await get(client, "/metrics/cohorts")
    assert [
        (r["cohort_month"], r["order_month"], r["cohort_size"], r["active_customers"])
        for r in cohorts
    ] == [("2024-01-01", "2024-01-01", 3, 3), ("2024-01-01", "2024-02-01", 3, 1)]
    assert cohorts[1]["retention_rate_pct"] == 33.33

    top = await get(client, "/metrics/top-customers")
    first = next(r for r in top if r["segment"] == "Enterprise")
    assert (first["region"], first["total_spent_cents"], first["order_count"]) == (
        "West",
        60000,
        4,
    )


async def test_top_n(client, source):
    await source.execute("UPDATE customers SET segment = 'SMB'")
    await source.execute(
        "INSERT INTO orders SELECT 'N' || customer_id, customer_id, '2024-03-01', 10, 'completed'"
        " FROM customers"
    )
    await refresh()
    rows = await get(client, "/metrics/top-customers?top_n=1")
    assert sorted(r["segment"] for r in rows) == ["Consumer", "Enterprise", "SMB"]
    assert (await client.get("/metrics/top-customers?top_n=9999")).status_code == 422


async def test_cached_until_invalidated(client, source):
    before = await get(client, "/metrics/revenue/by-region")
    await source.execute("DELETE FROM orders WHERE customer_id = 'CUST_1'")
    await capture()
    async with AsyncSessionLocal() as session:
        await run_all(session)
    assert await get(client, "/metrics/revenue/by-region") == before
    response = await client.post("/admin/cache/invalidate?prefix=revenue")
    assert response.json()["invalidated_keys_count"] == 1
    assert len(await get(client, "/metrics/revenue/by-region")) == len(before) - 1


async def test_same_question_at_once_is_one_query(client):
    misses = cache.stats()["misses"]
    answers = await asyncio.gather(
        *(get(client, "/metrics/cohorts") for _ in range(20))
    )
    assert all(a == answers[0] for a in answers)
    assert cache.stats()["misses"] == misses + 1


async def test_health(client, monkeypatch):
    assert (await client.get("/health")).json()["status"] == "healthy"

    class Broken:
        async def execute(self, *args):
            raise OSError("no route to secret-host")

    app.dependency_overrides[routes_health.get_session] = lambda: Broken()
    try:
        response = await client.get("/health")
    finally:
        app.dependency_overrides.clear()
    assert response.status_code == 503
    assert "secret-host" not in response.text


async def test_pipeline_health(client, source, warehouse):
    health = (await client.get("/health/pipelines")).json()
    assert problems(health) == []

    await source.execute("INSERT INTO customers VALUES ('CUST_4', 'West', 'SMB')")
    await capture()
    health = (await client.get("/health/pipelines")).json()
    assert problems(health) == ["dim_customer: 1 changes wait"]

    await warehouse.execute(
        "UPDATE warehouse.etl_run_history SET finished_at = now() - interval '2 days'"
    )
    health = (await client.get("/health/pipelines")).json()
    assert [p["stale"] for p in health["pipelines"]] == [True, True]


async def test_request_id_is_returned(client):
    response = await client.get("/health", headers={"X-Request-ID": "abc"})
    assert response.headers["X-Request-ID"] == "abc"
