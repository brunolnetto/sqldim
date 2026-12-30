"""The projection of a SOSE export, against tables worked out by hand (#204).

The export here is a few records in the format of SOSE.  SOSE is not installed in
this repository, so nothing here runs a simulation.
"""

from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Callable, Iterator
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
import pytest

from tests.dgm_ab import contract, edge_data, projection, situations
from tests.dgm_ab.edge_data import EDGE_CASES
from tests.dgm_ab.projection import ExportRefused, project

Records = dict[str, list[dict[str, Any]]]


def _entered(entity: str, state: str, at: str) -> dict[str, str]:
    return {"entity_id": entity, "state": state, "entered_at": at}


def _reading(key: str, kind: str, at: str, cause: str, carrier: str) -> dict[str, Any]:
    """Reading ``R2`` is the second one of parcel D1, and ``Q2`` that of D2."""
    parcel = {"R": "D1", "Q": "D2"}[key[0]]
    return {"entity_id": key, "delivery_id": parcel, "sequence": int(key[1]),
            "kind": kind, "carrier": carrier, "observed_at": at,
            "causation_id": cause}  # fmt: skip


def _count(warehouse: str, at: str, units: int) -> dict[str, Any]:
    return {"warehouse": warehouse, "sku": "boot", "counted_at": f"{at}:00+00:00",
            "counted_units": units}  # fmt: skip


def _returned(key: str, quantity: int, cents: int, reason: str | None) -> dict:
    return {"entity_id": key, "order_id": "O1", "line": 0, "sku": "boot",
            "quantity": quantity, "refund_due_minor": cents, "reason": reason}  # fmt: skip


def _reorder(
    quantity: int, at: str, received: str | None, cancelled: str | None
) -> dict:
    state = "received" if received else "cancelled" if cancelled else "ordered"
    return {"sku": "boot", "state": state, "quantity": quantity, "ordered_at": at,
            "received_at": received, "cancelled_at": cancelled}  # fmt: skip


CUT = "2024-01-12T12:00:00+00:00"
RECORDS: Records = {
    "entity.storefront_account": [
        {"entity_id": "A1", "account_number": 1, "birth_year": 1990},
        {"entity_id": "A2", "account_number": 2, "birth_year": None},
    ],
    "entity.storefront_account_revision": [
        {"entity_id": "V2", "account_id": "A1", "revision": 2, "region": "south",
         "segment": "home"},
        {"entity_id": "V1", "account_id": "A1", "revision": 1, "region": "north",
         "segment": "home"},
        {"entity_id": "V3", "account_id": "A2", "revision": 1, "region": "north",
         "segment": "home"},
    ],
    "state_entry.storefront_account_revision": [
        _entered("V1", "effective", "2024-01-01T08:00:00+00:00"),
        _entered("V1", "superseded", "2024-01-10T08:00:00+00:00"),
        _entered("V2", "effective", "2024-01-10T08:00:00+00:00"),
        _entered("V3", "effective", "2024-01-02T08:00:00+00:00"),
        _entered("V3", "ended", "2024-01-12T08:00:00+00:00"),  # the account is closed
    ],
    "entity.storefront_category": [
        {"entity_id": "K1", "category_key": "all", "parent_category_id": None},
        {"entity_id": "K2", "category_key": "boots", "parent_category_id": "K1"},
    ],
    "entity.storefront_sku": [
        {"sku_key": "boot", "brand": "Acme", "category_id": "K2"},
        {"sku_key": "wrap", "brand": "Bora", "category_id": None},
    ],
    "entity.storefront_order": [
        # placed on the 2nd in São Paulo, which is the 3rd in UTC
        {"entity_id": "O1", "account_id": "A1", "state": "released",
         "placed_at": "2024-01-02T22:30:00-03:00",
         "promised_delivery_at": "2024-01-06T01:30:00+00:00",
         "lines": [["boot", 3, 8990], ["wrap", 3, 10]]},
        {"entity_id": "O2", "account_id": "A2", "state": "released",
         "placed_at": "2024-01-11T09:00:00+00:00", "promised_delivery_at": None,
         "lines": [["wrap", 1, 10]]},
    ],
    "entity.storefront_order_contact": [
        {"order_id": "O1", "contact_id": f"C{n}", "campaign_key": key, "channel": ch}
        for n, (key, ch) in enumerate([("spring", "mail"), ("spring", "mail"),
                                       ("shoes", "web")])
    ],
    "entity.storefront_return_line": [
        _returned("T1", 1, 8000, None),
        _returned("T2", 1, 8990, "size"),  # asked for, and not back yet
    ],
    "state_entry.storefront_return_line": [
        _entered("T1", "requested", "2024-01-08T08:00:00+00:00"),
        _entered("T1", "received", "2024-01-10T08:00:00+00:00"),
        _entered("T2", "requested", "2024-01-11T08:00:00+00:00"),
    ],
    "entity.logistics_delivery": [
        {"entity_id": "D1", "storefront_order_id": "O1", "origin_warehouse": "main",
         "carrier": "fast", "handed_at": "2024-01-03T10:00:00+00:00",
         "promised_at": "2024-01-05T10:00:00+00:00",
         "items": [{"line": 0, "quantity": 2, "sku": "boot"},
                   {"line": 1, "quantity": 3, "sku": "wrap"}]},
        {"entity_id": "D2", "storefront_order_id": "O1", "origin_warehouse": "port",
         "carrier": "far", "handed_at": "2024-01-04T10:00:00+00:00",
         "promised_at": "2024-01-07T10:00:00+00:00",
         "items": [{"line": 0, "quantity": 1, "sku": "boot"}]},
    ],
    "entity.logistics_route_reading": [
        _reading("R1", "picked_up", "2024-01-03T10:20:00+00:00", "message", "fast"),
        _reading("R2", "carrier_handoff", "2024-01-04T09:00:00+00:00", "R1", "far"),
        _reading("R3", "exception", "2024-01-04T12:00:00+00:00", "R2", "far"),
        _reading("R4", "delivered", "2024-01-05T10:00:01+00:00", "R3", "far"),
        # the problem of D1 reaches D2, and is known before the pickup of D2
        _reading("Q1", "picked_up", "2024-01-04T10:30:00+00:00", "message", "far"),
        _reading("Q2", "exception", "2024-01-04T12:30:00+00:00", "R3", "far"),
    ],
    "state_entry.logistics_route_reading": [
        _entered("R1", "recorded", "2024-01-03T11:00:00+00:00"),
        _entered("R2", "recorded", "2024-01-04T09:00:00+00:00"),
        _entered("R3", "recorded", "2024-01-04T13:00:00+00:00"),
        _entered("R4", "recorded", "2024-01-05T11:00:00+00:00"),
        _entered("Q1", "recorded", "2024-01-04T15:00:00+00:00"),
        _entered("Q2", "recorded", "2024-01-04T13:00:00+00:00"),
    ],
    "entity.logistics_freight_charge": [
        {"delivery_id": "D1", "currency": "BRL", "amount_minor": 1001},
    ],
    "entity.warehouse_network_site": [
        {"name": "main", "country": "BR", "substitute": "port"},
        {"name": "port", "country": "UY", "substitute": None},
    ],
    "entity.warehouse_network_route": [
        {"origin": "main", "destination": "port", "hours": 1.5},
    ],
    "entity.warehouse_stock_count": [
        _count("main", "2024-01-02T00:00", 10),
        _count("main", "2024-01-04T00:00", 6),
        _count("main", "2024-01-06T00:00", 5),
        _count("port", "2024-01-06T12:00", 4),
        _count("port", "2024-01-08T10:00", 3),
        _count("port", "2024-01-12T00:00", 2),
    ],
    "entity.warehouse_stock_pick": [{"entity_id": "W1", "units_short": 0}],
    "entity.warehouse_replenishment": [
        _reorder(5, "2024-01-02T10:00:00+00:00", "2024-01-04T00:00:00+00:00", None),
        _reorder(7, "2024-01-05T10:00:00+00:00", None, "2024-01-06T10:00:00+00:00"),
        _reorder(9, "2024-01-08T10:00:00+00:00", None, None),
    ],
    "entity.p2p_supplier": [{"supplier": "one", "name": "One"}],
    "entity.p2p_supply_contract": [
        {"supplier": "one", "sku": "boot", "currency": "BRL", "valid_from": None,
         "valid_to": "2024-04-01T00:00:00+00:00"},
    ],
}  # fmt: skip


def write(where: Path, records: Records, **top: Any) -> Path:
    """*records* as an export: one partition, with the manifests of SOSE."""
    files, datasets = {}, []

    def put(name: str, text: str) -> None:
        (where / name).parent.mkdir(parents=True, exist_ok=True)
        (where / name).write_text(text, encoding="utf-8")
        files[name] = hashlib.sha256(text.encode()).hexdigest()

    for name, rows in records.items():
        put(f"run/{name}.jsonl", "".join(json.dumps(r) + "\n" for r in rows))
        columns = [{"name": c} for c in rows[0]]
        datasets.append({"name": name, "path": f"{name}.jsonl", "columns": columns})
    put("run/manifest.json", json.dumps({"datasets": datasets}))
    manifest = {"kind": projection.KIND, "manifest_version": projection.VERSION,
                "cut": {"logical_time": CUT}, "files": files, **top}  # fmt: skip
    (where / projection.MANIFEST).write_text(json.dumps(manifest), encoding="utf-8")
    return where


@pytest.fixture(scope="module")
def con(
    tmp_path_factory: pytest.TempPathFactory,
) -> Iterator[duckdb.DuckDBPyConnection]:
    with project(write(tmp_path_factory.mktemp("export"), RECORDS)) as c:
        yield c


def rows(con: duckdb.DuckDBPyConnection, table: str, columns: str = "*") -> list:
    return con.execute(f"SELECT {columns} FROM {table} ORDER BY ALL").fetchall()


def test_the_projection_reads_what_the_records_have() -> None:
    assert {n: set(c) for n, c in projection.READS.items()} == {
        n: set(r[0]) for n, r in RECORDS.items()
    }


def test_the_tables_satisfy_the_contract(con: duckdb.DuckDBPyConnection) -> None:
    assert contract.violations(con) == {}  # also: no table is left from the export


def test_versions_are_numbered_and_meet(con: duckdb.DuckDBPyConnection) -> None:
    start, change = datetime(2024, 1, 1, 8), datetime(2024, 1, 10, 8)
    assert rows(con, "dim_customer") == [
        (1, "A1", "Customer 1", "north", "home", 1990, start, change, False),
        (2, "A1", "Customer 1", "south", "home", 1990, change, None, True),
        (3, "A2", "Customer 2", "north", "home", None, datetime(2024, 1, 2, 8),
         datetime(2024, 1, 12, 8), False),  # closed: no version is current
    ]  # fmt: skip


def test_an_order_is_one_row_for_each_item_in_utc(
    con: duckdb.DuckDBPyConnection,
) -> None:
    day, promised, at = date(2024, 1, 3), date(2024, 1, 6), datetime(2024, 1, 3, 1, 30)
    boot, wrap = Decimal("89.90"), Decimal("0.10")
    assert rows(con, "fact_order_line") == [
        ("O1/0", "O1", "A1", "boot", day, promised, at, 3, boot, Decimal("269.70")),
        ("O1/1", "O1", "A1", "wrap", day, promised, at, 3, wrap, Decimal("0.30")),
        ("O2/0", "O2", "A2", "wrap", date(2024, 1, 11), None,
         datetime(2024, 1, 11, 9), 1, wrap, wrap),
    ]  # fmt: skip


def test_a_parcel_is_one_row_for_each_item_and_shares_its_freight(
    con: duckdb.DuckDBPyConnection,
) -> None:
    """10.01 for 5 units: 4.00 for two of them, and the rest for the other three."""
    some = "shipment_line_id, order_line_id, warehouse_id, carrier_id, due_at, "
    due, arrived = datetime(2024, 1, 5, 10), datetime(2024, 1, 5, 10, 0, 1)
    assert rows(
        con, "fact_shipment_line", some + "delivered_at, quantity, freight_cost"
    ) == [
        ("D1/0", "O1/0", "main", "fast", due, arrived, 2, Decimal("4.00")),
        ("D1/1", "O1/1", "main", "fast", due, arrived, 3, Decimal("6.01")),
        ("D2/0", "O1/0", "port", "far", datetime(2024, 1, 7, 10), None, 1, None),
    ]


def test_a_scan_is_one_row_for_each_item_of_the_parcel(
    con: duckdb.DuckDBPyConnection,
) -> None:
    some = "event_id, shipment_line_id, next_event_id, carrier_id, status, on_time"
    assert rows(con, "fact_delivery_event", some) == [
        ("Q1/0", "D2/0", "Q2/0", "far", "PICKED_UP", True),
        ("Q2/0", "D2/0", None, "far", "EXCEPTION", True),
        ("R1/0", "D1/0", "R2/0", "fast", "PICKED_UP", True),
        ("R1/1", "D1/1", "R2/1", "fast", "PICKED_UP", True),
        ("R2/0", "D1/0", "R3/0", "far", "IN_TRANSIT", True),
        ("R2/1", "D1/1", "R3/1", "far", "IN_TRANSIT", True),
        ("R3/0", "D1/0", "R4/0", "far", "EXCEPTION", True),
        ("R3/1", "D1/1", "R4/1", "far", "EXCEPTION", True),
        ("R4/0", "D1/0", None, "far", "DELIVERED", False),  # one second late
        ("R4/1", "D1/1", None, "far", "DELIVERED", False),
    ]
    assert rows(con, "fact_delivery_event", "DISTINCT occurred_at, loaded_at")[0] == (
        datetime(2024, 1, 3, 10, 20),
        datetime(2024, 1, 3, 11),
    )


def test_a_cause_is_of_the_same_item_or_of_all_items_of_another_parcel(
    con: duckdb.DuckDBPyConnection,
) -> None:
    assert rows(con, "bridge_event_cause") == [
        ("R1/0", "R2/0"),
        ("R1/1", "R2/1"),
        ("R2/0", "R3/0"),
        ("R2/1", "R3/1"),
        ("R3/0", "Q2/0"),
        ("R3/0", "R4/0"),
        ("R3/1", "Q2/0"),
        ("R3/1", "R4/1"),
    ]


def test_a_return_counts_when_the_units_are_back(
    con: duckdb.DuckDBPyConnection,
) -> None:
    """At the instant a version starts, it is the version in force."""
    back = datetime(2024, 1, 10, 8)
    assert rows(con, "fact_return_line") == [
        ("T1", "O1/0", 2, "boot", back.date(), back, 1, Decimal("80.00"), None)
    ]


def test_stock_is_what_each_count_found(con: duckdb.DuckDBPyConnection) -> None:
    """A count at midnight is of the day that ends, and before what happens then."""
    assert rows(con, "fact_inventory_snapshot") == [
        (date(2024, 1, 1), "main", "boot", 10, 0),
        (date(2024, 1, 3), "main", "boot", 6, 5),  # received at that midnight
        (date(2024, 1, 5), "main", "boot", 5, 7),
        (date(2024, 1, 6), "port", "boot", 4, 0),  # cancelled at 10:00
        (date(2024, 1, 8), "port", "boot", 3, 0),  # ordered at that instant
        (date(2024, 1, 11), "port", "boot", 2, 9),
    ]


def test_the_other_tables(con: duckdb.DuckDBPyConnection) -> None:
    assert rows(con, "dim_product") == [
        ("boot", "boot", "Acme", "K2"),
        ("wrap", "wrap", "Bora", None),
    ]
    assert rows(con, "dim_category") == [("K1", "all", None), ("K2", "boots", "K1")]
    assert rows(con, "dim_carrier") == [("far", "far"), ("fast", "fast")]
    assert rows(con, "dim_supplier") == [("one", "One")]
    assert rows(con, "dim_campaign") == [
        ("shoes", "shoes", "web"),
        ("spring", "spring", "mail"),
    ]
    assert rows(con, "dim_warehouse") == [
        ("main", "main", "BR", "port"),
        ("port", "port", "UY", None),
    ]
    assert rows(con, "bridge_warehouse_route") == [("main", "port", 1.5)]
    end = datetime(2024, 4, 1)
    assert rows(con, "bridge_product_supplier") == [("boot", "one", None, end)]
    assert rows(con, "bridge_order_campaign") == [
        (line, key, pytest.approx(weight))
        for line in ("O1/0", "O1/1")
        for key, weight in (("shoes", 1 / 3), ("spring", 2 / 3))
    ]
    days = rows(con, "dim_date")
    assert (len(days), days[0][0], days[-1][0]) == (
        31,
        date(2024, 1, 1),
        date(2024, 1, 31),
    )


# --------------------------------------------------------------------------
# What is refused
# --------------------------------------------------------------------------


def _set(dataset: str, column: str, value: Any) -> Callable[[Records], None]:
    def change(records: Records) -> None:
        records[dataset][0][column] = value

    return change


BAD: dict[str, Callable[[Records], None]] = {
    "order-without-account": _set("entity.storefront_order", "account_id", None),
    "cancelled-order": _set("entity.storefront_order", "state", "cancelled"),
    "short-pick": _set("entity.warehouse_stock_pick", "units_short", 1),
    "several-currencies": _set("entity.p2p_supply_contract", "currency", "USD"),
    "cancelled-reorder-without-date": _set(
        "entity.warehouse_replenishment", "state", "cancelled"
    ),
    "unknown-reading": _set("entity.logistics_route_reading", "kind", "lost"),
    "unknown-cause": lambda records: records["entity.logistics_route_reading"][
        1
    ].update(causation_id="message"),
}


@pytest.mark.parametrize("name", projection.REFUSED)
def test_a_record_that_the_model_cannot_hold_is_refused(
    name: str, tmp_path: Path
) -> None:
    records = copy.deepcopy(RECORDS)
    BAD[name](records)
    with pytest.raises(ExportRefused, match=rf"^{name} \(1, as .*\): [^\n]*$"):
        project(write(tmp_path, records))


def test_a_changed_file_is_refused(tmp_path: Path) -> None:
    write(tmp_path, RECORDS)
    file = tmp_path / "run" / "entity.p2p_supplier.jsonl"
    file.write_text(file.read_text().replace("One", "Uno"))
    with pytest.raises(ExportRefused, match="p2p_supplier.jsonl is not the file"):
        project(tmp_path)


@pytest.mark.parametrize("top", [{"kind": "other"}, {"manifest_version": 2}])
def test_another_format_is_refused(top: dict[str, Any], tmp_path: Path) -> None:
    with pytest.raises(ExportRefused, match="not a sose.commerce_export of version 1"):
        project(write(tmp_path, RECORDS, **top))


def test_a_missing_dataset_or_column_is_not_read_as_empty(tmp_path: Path) -> None:
    records = copy.deepcopy(RECORDS)
    del records["entity.storefront_return_line"]
    with pytest.raises(ExportRefused, match="no entity.storefront_return_line"):
        project(write(tmp_path / "a", records))
    records = copy.deepcopy(RECORDS)
    for row in records["entity.storefront_return_line"]:
        del row["reason"]
    with pytest.raises(ExportRefused, match="return_line with reason$"):
        project(write(tmp_path / "b", records))


def test_a_column_that_no_record_has_is_read_as_null(tmp_path: Path) -> None:
    """SOSE writes ``cancelled_at`` only if some reorder was cancelled."""
    never, absent = copy.deepcopy(RECORDS), copy.deepcopy(RECORDS)
    name = "entity.warehouse_replenishment"
    for records in (never, absent):
        records[name] = [r for r in records[name] if r["state"] != "cancelled"]
    for row in absent[name]:
        del row["cancelled_at"]
    table = "fact_inventory_snapshot"
    with (
        project(write(tmp_path / "null", never)) as one,
        project(write(tmp_path / "absent", absent)) as other,
    ):
        assert rows(one, table) == rows(other, table)

    absent[name][0]["state"] = "cancelled"  # but a cancelled one needs its date
    with pytest.raises(ExportRefused, match="^cancelled-reorder-without-date"):
        project(write(tmp_path / "cancelled", absent))


# --------------------------------------------------------------------------
# The situations
# --------------------------------------------------------------------------


def test_each_edge_case_is_found_in_the_shop() -> None:
    assert list(situations.SITUATIONS) == [c.slug for c in EDGE_CASES]
    with edge_data.shop() as shop:
        assert situations.missing(shop) == []


def test_what_the_simulation_lacks_is_an_edge_case_of_the_shop() -> None:
    assert set(projection.NOT_SIMULATED) <= set(situations.SITUATIONS)


def test_the_records_of_the_hard_cases_become_the_cases(
    con: duckdb.DuckDBPyConnection,
) -> None:
    """The data is not missing them because of the projection."""
    hard = {"customer-left", "late-event", "exception-before-arrival", "stock-dates",
            "cause-across-parcels"}  # fmt: skip
    assert set(projection.NOT_SIMULATED) <= hard
    assert hard.isdisjoint(situations.missing(con))


def test_a_situation_that_is_not_there_is_reported() -> None:
    changes = {
        "exception-before-arrival": "UPDATE fact_delivery_event "
        "SET status = 'IN_TRANSIT'",
        "late-event": "UPDATE fact_delivery_event SET loaded_at = occurred_at",
        "customer-left": "DELETE FROM dim_customer WHERE customer_id = 'C6'",
        "mutual-backup": "UPDATE dim_warehouse SET backup_id = NULL",
    }
    for name, change in changes.items():
        with edge_data.shop() as shop:
            shop.execute(change)
            assert name in situations.missing(shop)
