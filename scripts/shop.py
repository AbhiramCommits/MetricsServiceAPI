"""Plays the shop: writes real orders into its database, one transaction per invoice.

The orders are from Online Retail II (UCI, CC BY 4.0): two years of a British online
shop. Invoices without a customer number are left out. The data has no customer
segments, so the shop here gives each customer one by what they spent so far. That and
customers whose country changes are the changes the warehouse has to keep history of.
"""

from __future__ import annotations

import argparse
import asyncio
import csv
import io
import time
import zipfile
from collections.abc import Iterator
from datetime import date
from pathlib import Path

import asyncpg

from metrics_service.config import settings

URL = "https://archive.ics.uci.edu/static/public/502/online+retail+ii.zip"
ORDERS = Path("data/orders.csv")


def fetch() -> None:
    """Downloads the data and adds up the lines of each invoice."""
    import httpx
    import openpyxl

    archive = httpx.get(URL, timeout=300, follow_redirects=True).raise_for_status()
    with zipfile.ZipFile(io.BytesIO(archive.content)) as z:
        book = openpyxl.load_workbook(
            io.BytesIO(z.read("online_retail_II.xlsx")), read_only=True
        )
    lines = [
        row
        for sheet in book.worksheets
        for row in sheet.iter_rows(min_row=2, values_only=True)
    ]
    ORDERS.parent.mkdir(exist_ok=True)
    with ORDERS.open("w", newline="") as out:
        csv.writer(out).writerows(invoices(lines, len_first=book.worksheets[0].max_row))


def invoices(lines: list[tuple], len_first: int) -> list[tuple]:
    """(time, invoice, customer, country, cents), oldest first."""
    totals: dict[str, list] = {}
    first_sheet: set[str] = set()
    for number, line in enumerate(lines, start=2):
        invoice, _, _, quantity, at, price, customer, country = line
        invoice = str(invoice)
        if number <= len_first:
            first_sheet.add(invoice)
        elif invoice in first_sheet:
            continue  # the sheets overlap by nine days in December 2010
        if customer is None:
            continue
        total = totals.setdefault(invoice, [at, invoice, int(customer), country, 0])
        total[4] += round(quantity * float(price) * 100)
    return sorted(tuple(t) for t in totals.values())


def segment(spent_cents: int) -> str:
    if spent_cents >= 1_000_000:
        return "key account"
    return "regular" if spent_cents >= 100_000 else "new"


def operations(copy: int = 0) -> Iterator[list[tuple]]:
    """One list per transaction: ("customer", ...) and ("order", ...) rows to write."""
    customers: dict[str, tuple[str, str]] = {}
    spent: dict[str, int] = {}
    with ORDERS.open(newline="") as f:
        for at, invoice, number, country, cents in csv.reader(f):
            cid = f"{number}-{copy}" if copy else number
            # The invoice number of a credit note starts with C.
            status = "returned" if invoice.startswith("C") else "completed"
            rows: list[tuple] = []
            before = segment(spent.get(cid, 0))
            if customers.get(cid) != (country, before):
                rows.append(("customer", cid, country, before))
            oid = f"{invoice}-{copy}" if copy else invoice
            day = date.fromisoformat(at[:10])
            rows.append(("order", oid, cid, day, int(cents), status))
            spent[cid] = spent.get(cid, 0) + int(cents)
            after = segment(spent[cid])
            if after != before:
                rows.append(("customer", cid, country, after))
            customers[cid] = (country, after)
            yield rows


async def write(conn: asyncpg.Connection, rows: list[tuple]) -> None:
    async with conn.transaction():
        for kind, *values in rows:
            if kind == "customer":
                await conn.execute(
                    "INSERT INTO customers VALUES ($1, $2, $3) ON CONFLICT (customer_id)"
                    " DO UPDATE SET region = $2, segment = $3",
                    *values,
                )
            else:
                await conn.execute(
                    "INSERT INTO orders VALUES ($1, $2, $3, $4, $5)", *values
                )


async def main(skip: int, count: int | None, per_second: float) -> None:
    conn = await asyncpg.connect(settings.SOURCE_DATABASE_URL)
    started = time.monotonic()
    written = 0
    try:
        for number, rows in enumerate(operations()):
            if number < skip:
                continue
            if count is not None and written >= count:
                break
            await write(conn, rows)
            written += 1
            if per_second:
                ahead = written / per_second - (time.monotonic() - started)
                await asyncio.sleep(max(0, ahead))
    finally:
        await conn.close()
    print(f"{written} orders in {time.monotonic() - started:.1f} s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Writes real orders into the shop.")
    parser.add_argument("--skip", type=int, default=0, help="orders already written")
    parser.add_argument("--count", type=int, help="stop after this many")
    parser.add_argument("--per-second", type=float, default=0, help="0: full speed")
    args = parser.parse_args()
    if not ORDERS.exists():
        print("Downloading Online Retail II (45 MB)")
        fetch()
    asyncio.run(main(args.skip, args.count, args.per_second))
