"""Creates the tables in the warehouse and in the shop's database."""

import asyncio

import asyncpg

from metrics_service.config import settings
from metrics_service.sql import read_sql


async def apply(url: str, sql_file: str) -> None:
    conn = await asyncpg.connect(url.replace("postgresql+asyncpg://", "postgresql://"))
    try:
        await conn.execute(read_sql(sql_file))
    finally:
        await conn.close()


async def main() -> None:
    await apply(settings.SOURCE_DATABASE_URL, "source.sql")
    await apply(settings.DATABASE_URL, "schema.sql")


if __name__ == "__main__":
    asyncio.run(main())
