"""Moves changes from staging into the star schema."""

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession

from metrics_service.etl.run_history import track_run
from metrics_service.etl.watermark import get_watermark, set_watermark
from metrics_service.sql import read_sql

# Only one load at a time, whoever starts it. Released at the end of the transaction.
LOAD_LOCK = 7_001


async def _load(
    session: AsyncSession, table_name: str, sql_file: str, upper_sql: str
) -> dict:
    async with track_run(session, table_name) as run:
        await session.execute(
            text("SELECT pg_advisory_xact_lock(:k)"), {"k": LOAD_LOCK}
        )
        watermark = await get_watermark(session, table_name)
        upper = (await session.execute(text(upper_sql))).scalar_one_or_none() or 0
        if upper <= watermark:
            return run

        params = {"watermark": watermark, "upper": upper}
        for statement in read_sql(sql_file).split("-- step:")[1:]:
            # The rest of the marker's line is its title.
            query = text(statement.split("\n", 1)[1])
            result = await session.execute(
                query, {name: params[name] for name in query.compile().params}
            )
        counts = result.one()
        run.update(
            inserted=counts.inserted,
            updated=counts.updated,
            deleted=counts.deleted,
            watermark_after=upper,
        )
        await set_watermark(session, table_name, upper)
        return run


async def load_dim_customer(session: AsyncSession) -> dict:
    return await _load(
        session,
        "dim_customer",
        "load_dim_customer.sql",
        "SELECT greatest((SELECT max(change_id) FROM staging.stg_customers),"
        " (SELECT max(change_id) FROM staging.stg_orders))",
    )


async def load_fact_orders(session: AsyncSession) -> dict:
    # Orders wait until the customers up to the same change are loaded.
    return await _load(
        session,
        "fact_orders",
        "load_fact_orders.sql",
        "SELECT last_change_id FROM warehouse.etl_watermark"
        " WHERE table_name = 'dim_customer'",
    )


async def run_all(session: AsyncSession) -> dict:
    customers = await load_dim_customer(session)
    orders = await load_fact_orders(session)
    return {"dim_customer": customers, "fact_orders": orders}
