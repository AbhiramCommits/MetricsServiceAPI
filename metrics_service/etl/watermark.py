from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession


async def get_watermark(session: AsyncSession, table_name: str) -> int:
    """The last change already loaded into this table, 0 if there is none."""
    result = await session.execute(
        text(
            "SELECT last_change_id FROM warehouse.etl_watermark WHERE table_name = :t"
        ),
        {"t": table_name},
    )
    return result.scalar_one_or_none() or 0


async def set_watermark(session: AsyncSession, table_name: str, change_id: int) -> None:
    """Does not commit: the watermark must move together with the rows it covers."""
    await session.execute(
        text("""
            INSERT INTO warehouse.etl_watermark (table_name, last_change_id)
            VALUES (:t, :id)
            ON CONFLICT (table_name) DO UPDATE
            SET last_change_id = EXCLUDED.last_change_id, updated_at = now()
        """),
        {"t": table_name, "id": change_id},
    )
