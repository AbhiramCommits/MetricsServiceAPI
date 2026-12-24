"""Brings the warehouse up to date with the source database."""

import argparse
import asyncio
import json
import time

from metrics_service.db import AsyncSessionLocal
from metrics_service.etl.capture import NoSnapshot, capture, snapshot
from metrics_service.etl.loader import load_dim_customer, load_fact_orders

STEPS = ("capture", "dim_customer", "fact_orders")


async def run(step: str, take_snapshot: bool) -> dict:
    result: dict = {}
    if take_snapshot:
        result["snapshot"] = await snapshot()
    for name in STEPS if step == "all" else (step,):
        started = time.perf_counter()
        if name == "capture":
            try:
                counts = await capture()
            except NoSnapshot:
                counts = {"snapshot": await snapshot()}
        else:
            load = load_dim_customer if name == "dim_customer" else load_fact_orders
            async with AsyncSessionLocal() as session:
                counts = await load(session)
        result[name] = {**counts, "seconds": round(time.perf_counter() - started, 3)}
    return result


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--step", choices=[*STEPS, "all"], default="all")
    parser.add_argument(
        "--snapshot",
        action="store_true",
        help="empty the warehouse and copy the source from scratch first",
    )
    args = parser.parse_args()
    print(json.dumps(asyncio.run(run(args.step, args.snapshot)), default=str, indent=2))
