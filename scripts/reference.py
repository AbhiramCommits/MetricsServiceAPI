"""What the warehouse should hold, worked out in plain Python from the same operations.

Shares no code with the capture or the SQL, so a mistake there shows up as a difference.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass
class Reference:
    customers: dict[str, tuple] = field(default_factory=dict)
    orders: dict[str, tuple] = field(default_factory=dict)
    # customer -> [(region, segment, still current)]
    versions: dict[str, list[tuple]] = field(default_factory=dict)
    # order -> which version of its customer it belongs to
    linked: dict[str, int] = field(default_factory=dict)

    def put_customer(self, cid: str, region: str, segment: str) -> None:
        if self.customers.get(cid) != (region, segment):
            history = self.versions.setdefault(cid, [])
            if cid in self.customers:
                history[-1] = (*history[-1][:2], False)
            history.append((region, segment, True))
            self.customers[cid] = (region, segment)

    def drop_customer(self, cid: str) -> None:
        del self.customers[cid]
        self.versions[cid][-1] = (*self.versions[cid][-1][:2], False)

    def put_order(self, oid: str, cid: str, *rest) -> None:
        if oid not in self.orders or self.orders[oid][0] != cid:
            self.linked[oid] = len(self.versions[cid]) - 1
        self.orders[oid] = (cid, *rest)

    def drop_order(self, oid: str) -> None:
        del self.orders[oid]
        del self.linked[oid]


async def differences(warehouse, expected: Reference) -> list[str]:
    """Compares the warehouse with the reference, row by row."""
    versions: dict[str, list[tuple]] = {}
    number: dict[int, tuple[str, int]] = {}
    problems = []
    last_end: dict[str, int] = {}
    for row in await warehouse.fetch(
        "SELECT * FROM warehouse.dim_customer ORDER BY customer_id, from_change_id"
    ):
        cid = row["customer_id"]
        if row["from_change_id"] < last_end.get(cid, 0):
            problems.append(f"{cid}: versions overlap")
        last_end[cid] = row["to_change_id"] or 2**62
        history = versions.setdefault(cid, [])
        number[row["customer_sk"]] = (cid, len(history))
        history.append((row["region"], row["segment"], row["is_current"]))
    orders, linked = {}, {}
    for row in await warehouse.fetch("SELECT * FROM warehouse.fact_orders"):
        cid, version = number[row["customer_sk"]]
        orders[row["order_id"]] = (
            cid,
            row["order_date"],
            row["amount_cents"],
            row["status"],
        )
        linked[row["order_id"]] = version
    for name, got, want in (
        ("versions", versions, expected.versions),
        ("orders", orders, expected.orders),
        ("linked", linked, expected.linked),
    ):
        for key in got.keys() | want.keys():
            if got.get(key) != want.get(key):
                problems.append(
                    f"{name} {key}: got {got.get(key)}, want {want.get(key)}"
                )
    return problems
