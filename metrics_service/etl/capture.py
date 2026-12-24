"""Copies committed changes from the source database's log into staging.

The source is PostgreSQL with logical replication and the wal2json plugin. A
replication slot keeps the log until we confirm that we have it. Each batch and the
log position it reaches are written to the warehouse in one transaction, and only
then confirmed to the source. After a crash in between, the source sends the batch
again and the stored position tells us to skip it.
"""

import json
import logging
import re
from dataclasses import dataclass, field
from datetime import datetime

import asyncpg
import psycopg2
from psycopg2.extras import LogicalReplicationConnection

from metrics_service.config import settings

logger = logging.getLogger("metrics_service.etl")

CAPTURE_LOCK = 7_000
COLUMNS = {
    "customers": ("customer_id", "region", "segment"),
    "orders": ("order_id", "customer_id", "order_date", "amount_cents", "status"),
}
# The log returns dates as text.
CONVERT = {"order_date": lambda value: datetime.strptime(value, "%Y-%m-%d").date()}


class NoSnapshot(RuntimeError):
    """The warehouse is new. Changes alone would miss the rows already there."""


@dataclass
class Batch:
    """Changes of whole source transactions, in commit order."""

    customers: list[tuple] = field(default_factory=list)
    orders: list[tuple] = field(default_factory=list)
    transactions: int = 0
    end: str | None = None


def slot_name() -> str:
    """Slot names belong to the whole server, so ours includes the database."""
    database = settings.SOURCE_DATABASE_URL.rsplit("/", 1)[-1].split("?")[0]
    return "warehouse_" + re.sub(r"[^a-z0-9_]", "_", database.lower())


def lsn_to_int(lsn: str) -> int:
    high, low = lsn.split("/")
    return (int(high, 16) << 32) + int(low, 16)


def parse(messages: list[str], after: str, next_id: int) -> tuple[Batch, int]:
    """Turns wal2json messages (format 2) into staging rows.

    Transactions that end at or before `after` are in staging already.
    """
    batch = Batch()
    pending: list[tuple[str, str, dict]] = []
    for raw in messages:
        message = json.loads(raw)
        action = message["action"]
        if action == "B":
            pending = []
        elif action in ("I", "U", "D"):
            table = message["table"]
            # The key as it was before an update or delete.
            old = {c["name"]: c["value"] for c in message.get("identity", [])}
            if action == "D":
                pending.append((table, "D", old))
                continue
            row = {c["name"]: c["value"] for c in message["columns"]}
            key = COLUMNS[table][0]
            if missing := set(COLUMNS[table]) - set(row):
                raise RuntimeError(f"{table}: the log has no value for {missing}")
            if action == "U" and old and old[key] != row[key]:
                # A changed key is a new row to the warehouse.
                pending.append((table, "D", {key: old[key]}))
                action = "I"
            pending.append((table, action, row))
        elif action == "T":
            raise RuntimeError(f"{message['table']} was truncated: take a new snapshot")
        elif action == "C":
            batch.end = end = message["nextlsn"]
            if lsn_to_int(end) <= lsn_to_int(after) or not pending:
                continue
            batch.transactions += 1
            committed_at = datetime.fromisoformat(message["timestamp"])
            for table, op, row in pending:
                values = [
                    CONVERT.get(name, lambda value: value)(row[name])
                    if row.get(name) is not None
                    else None
                    for name in COLUMNS[table]
                ]
                getattr(batch, table).append((next_id, op, committed_at, *values))
                next_id += 1
    return batch, next_id


async def _connect(url: str) -> asyncpg.Connection:
    return await asyncpg.connect(url.replace("postgresql+asyncpg://", "postgresql://"))


async def capture(max_changes: int = 10_000) -> dict:
    """Copies everything committed on the source since the last call."""
    source = await _connect(settings.SOURCE_DATABASE_URL)
    warehouse = await _connect(settings.DATABASE_URL)
    totals = {"transactions": 0, "customers": 0, "orders": 0}
    try:
        await warehouse.execute("SELECT pg_advisory_lock($1)", CAPTURE_LOCK)
        position = await warehouse.fetchval(
            "SELECT lsn::text FROM staging.cdc_position WHERE slot_name = $1",
            slot_name(),
        )
        if position is None:
            raise NoSnapshot("Nothing copied yet: take a snapshot first")
        kept_from = await source.fetchval(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots"
            " WHERE slot_name = $1",
            slot_name(),
        )
        if kept_from is None or lsn_to_int(kept_from) > lsn_to_int(position):
            raise RuntimeError(
                "The source dropped changes we never read: take a new snapshot"
            )
        # Stop at the log's end as of now, so a busy source can't keep us here forever.
        target = await source.fetchval("SELECT pg_current_wal_lsn()::text")
        while True:
            messages = await source.fetch(
                """
                SELECT data FROM pg_logical_slot_peek_changes($1, $2::text::pg_lsn, $3,
                    'format-version', '2', 'include-lsn', 'true', 'include-timestamp', 'true',
                    'add-tables', 'public.customers,public.orders')
                """,
                slot_name(),
                target,
                max_changes,
            )
            next_id = await warehouse.fetchval("SELECT nextval('staging.change_id')")
            batch, next_id = parse([m["data"] for m in messages], position, next_id)
            if batch.end is None:
                break
            # A batch repeated after a crash can end before the stored position, which
            # must never move back.
            if lsn_to_int(batch.end) > lsn_to_int(position):
                async with warehouse.transaction():
                    await _copy(warehouse, batch, next_id)
                    await _save_position(warehouse, batch.end)
                position = batch.end
            await confirm(source, batch.end)
            totals["transactions"] += batch.transactions
            totals["customers"] += len(batch.customers)
            totals["orders"] += len(batch.orders)
        logger.info("capture_finished", extra=totals)
        return totals
    finally:
        await source.close()
        await warehouse.close()


async def confirm(source: asyncpg.Connection, lsn: str) -> None:
    """Lets the source delete its log up to here."""
    await source.execute(
        "SELECT pg_replication_slot_advance($1, $2::text::pg_lsn)", slot_name(), lsn
    )


async def _copy(warehouse: asyncpg.Connection, batch: Batch, next_id: int) -> None:
    for table in COLUMNS:
        rows = getattr(batch, table)
        if rows:
            await warehouse.copy_records_to_table(
                f"stg_{table}",
                schema_name="staging",
                records=rows,
                columns=["change_id", "op", "committed_at", *COLUMNS[table]],
            )
    await warehouse.execute("SELECT setval('staging.change_id', $1)", next_id)


async def _save_position(warehouse: asyncpg.Connection, lsn: str) -> None:
    await warehouse.execute(
        """
        INSERT INTO staging.cdc_position (slot_name, lsn) VALUES ($1, $2::text::pg_lsn)
        ON CONFLICT (slot_name) DO UPDATE SET lsn = EXCLUDED.lsn, updated_at = now()
        """,
        slot_name(),
        lsn,
    )


async def snapshot() -> dict:
    """Starts over: a new slot, plus a copy of both tables exactly as of that point."""
    dsn = settings.SOURCE_DATABASE_URL.replace("postgresql+asyncpg://", "postgresql://")
    source = await _connect(settings.SOURCE_DATABASE_URL)
    warehouse = await _connect(settings.DATABASE_URL)
    # Creating the slot over the replication protocol also exports a snapshot that
    # ends exactly where the slot starts. It lives as long as this connection.
    replication = psycopg2.connect(dsn, connection_factory=LogicalReplicationConnection)
    try:
        await warehouse.execute("SELECT pg_advisory_lock($1)", CAPTURE_LOCK)
        await source.execute(
            "SELECT pg_drop_replication_slot(slot_name) FROM pg_replication_slots"
            " WHERE slot_name = $1",
            slot_name(),
        )
        with replication.cursor() as cursor:
            cursor.create_replication_slot(slot_name(), output_plugin="wal2json")
            _, start, exported, _ = cursor.fetchone()
        async with warehouse.transaction():
            await warehouse.execute(
                "TRUNCATE staging.stg_customers, staging.stg_orders,"
                " warehouse.fact_orders, warehouse.dim_customer, warehouse.etl_watermark"
            )
            counts = {}
            async with source.transaction(isolation="repeatable_read", readonly=True):
                await source.execute(f"SET TRANSACTION SNAPSHOT '{exported}'")
                taken_at = await source.fetchval("SELECT now()")
                next_id = await warehouse.fetchval(
                    "SELECT nextval('staging.change_id')"
                )
                batch = Batch()
                for table, columns in COLUMNS.items():
                    rows = await source.fetch(
                        f"SELECT {', '.join(columns)} FROM public.{table}"
                    )
                    setattr(
                        batch,
                        table,
                        [
                            (next_id + i, "I", taken_at, *row)
                            for i, row in enumerate(rows)
                        ],
                    )
                    next_id += len(rows)
                    counts[table] = len(rows)
            await _copy(warehouse, batch, next_id)
            await _save_position(warehouse, start)
        return counts
    finally:
        replication.close()
        await source.close()
        await warehouse.close()
