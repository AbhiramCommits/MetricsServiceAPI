"""Tests run against two real databases, `shop_test` and `warehouse_test`, next to the
ones from docker compose. A single event loop keeps the engine's pool usable throughout.
"""

from __future__ import annotations

import os
from datetime import date

import asyncpg
import pytest_asyncio

for variable, default in (
    ("SOURCE_DATABASE_URL", "postgresql://postgres:postgres@localhost:5434/shop"),
    (
        "DATABASE_URL",
        "postgresql+asyncpg://postgres:postgres@localhost:5435/warehouse",
    ),
):
    # Never the databases in use: the tests empty theirs.
    os.environ[variable] = os.environ.get(variable, default) + "_test"

from metrics_service.config import settings  # noqa: E402
from metrics_service.db import AsyncSessionLocal  # noqa: E402
from metrics_service.etl.capture import slot_name, snapshot  # noqa: E402
from metrics_service.etl.loader import run_all  # noqa: E402
from scripts.apply_schema import main as apply_schemas  # noqa: E402

CUSTOMERS = [
    ("CUST_1", "North", "Enterprise"),
    ("CUST_2", "South", "SMB"),
    ("CUST_3", "East", "Consumer"),
]

ORDERS = [
    ("ORD_1", "CUST_1", date(2024, 1, 1), 10000, "completed"),
    ("ORD_2", "CUST_1", date(2024, 1, 2), 20000, "completed"),
    ("ORD_3", "CUST_2", date(2024, 1, 1), 5000, "pending"),
    ("ORD_4", "CUST_2", date(2024, 1, 9), 15000, "completed"),
    ("ORD_5", "CUST_3", date(2024, 1, 1), 7000, "completed"),
    ("ORD_6", "CUST_3", date(2024, 1, 2), 3000, "completed"),
    ("ORD_7", "CUST_1", date(2024, 1, 15), 25000, "completed"),
]


def plain(url: str) -> str:
    return url.replace("postgresql+asyncpg://", "postgresql://")


async def recreate(url: str) -> None:
    server, name = plain(url).rsplit("/", 1)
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


@pytest_asyncio.fixture(scope="session", autouse=True)
async def databases():
    await recreate(settings.SOURCE_DATABASE_URL)
    await recreate(settings.DATABASE_URL)
    await apply_schemas()
    yield
    conn = await asyncpg.connect(plain(settings.SOURCE_DATABASE_URL))
    await conn.execute(
        "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
        " WHERE slot_name = $1",
        slot_name(),
    )
    await conn.close()


@pytest_asyncio.fixture
async def source():
    conn = await asyncpg.connect(plain(settings.SOURCE_DATABASE_URL))
    yield conn
    await conn.close()


@pytest_asyncio.fixture
async def warehouse():
    conn = await asyncpg.connect(plain(settings.DATABASE_URL))
    yield conn
    await conn.close()


@pytest_asyncio.fixture
async def loaded(source, warehouse):
    """The small dataset above, copied with a snapshot and loaded."""
    await source.execute("TRUNCATE customers, orders")
    await source.executemany("INSERT INTO customers VALUES ($1, $2, $3)", CUSTOMERS)
    await source.executemany("INSERT INTO orders VALUES ($1, $2, $3, $4, $5)", ORDERS)
    await snapshot()
    async with AsyncSessionLocal() as session:
        await run_all(session)
