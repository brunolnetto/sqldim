"""From a SOSE commerce export to the tables of the reference model (AB-04, #204).

SOSE simulates the shop and writes what happened: orders, parcels, scans, stock
movements.  :func:`project` turns those records into the tables of ``model.py``.
It adds no row that the simulation did not produce; the calendar is the only
table made here.

The model has no place for some records, for example an order that was
cancelled.  They are not left out in silence: :data:`REFUSED` lists them, and an
export that has one is refused.  The configuration of the simulation decides
that they do not happen.

Run it on an export, to see the rules that the data breaks and the situations
that it has::

    PYTHONPATH=. python -m tests.dgm_ab.projection EXPORT_DIRECTORY
"""

from __future__ import annotations

import hashlib
import json
import sys
from pathlib import Path
from typing import Any

import duckdb

from tests.dgm_ab import contract, model
from tests.dgm_ab.situations import missing

MANIFEST = "commerce-manifest.json"
KIND, VERSION = "sose.commerce_export", 1

_TEXT, _INT, _ITEMS = "VARCHAR", "BIGINT", "STRUCT(line BIGINT, quantity BIGINT)[]"
_STATE = {"entity_id": _TEXT, "state": _TEXT, "entered_at": _TEXT}


def _text(*names: str) -> dict[str, str]:
    return dict.fromkeys(names, _TEXT)


READS: dict[str, dict[str, str]] = {
    "entity.storefront_account": {
        **_text("entity_id"), "account_number": _INT, "birth_year": _INT},
    "entity.storefront_account_revision": {
        **_text("entity_id", "account_id", "region", "segment"), "revision": _INT},
    "state_entry.storefront_account_revision": _STATE,
    "entity.storefront_category": _text(
        "entity_id", "category_key", "parent_category_id"),
    "entity.storefront_sku": _text("sku_key", "brand", "category_id"),
    "entity.storefront_order": {
        **_text("entity_id", "account_id", "state", "placed_at",
                "promised_delivery_at"), "lines": "JSON[]"},
    "entity.storefront_order_contact": _text(
        "order_id", "contact_id", "campaign_key", "channel"),
    "entity.storefront_return_line": {
        **_text("entity_id", "order_id", "sku", "reason"),
        "line": _INT, "quantity": _INT, "refund_due_minor": _INT},
    "state_entry.storefront_return_line": _STATE,
    "entity.logistics_delivery": {
        **_text("entity_id", "storefront_order_id", "origin_warehouse", "carrier",
                "handed_at", "promised_at"), "items": _ITEMS},
    "entity.logistics_route_reading": {
        **_text("entity_id", "delivery_id", "kind", "carrier", "observed_at",
                "causation_id"), "sequence": _INT},
    "state_entry.logistics_route_reading": _STATE,
    "entity.logistics_freight_charge": {
        **_text("delivery_id", "currency"), "amount_minor": _INT},
    "entity.warehouse_network_site": _text("name", "country", "substitute"),
    "entity.warehouse_network_route": {
        **_text("origin", "destination"), "hours": "DOUBLE"},
    "entity.warehouse_stock_position": {
        **_text("entity_id", "warehouse", "sku", "created_at"),
        "opening_on_hand": _INT},
    "entity.warehouse_stock_movement": {
        **_text("position_id", "moved_at"), "quantity": _INT},
    "entity.warehouse_stock_pick": {**_text("entity_id"), "units_short": _INT},
    "entity.warehouse_replenishment": {
        **_text("sku", "state", "ordered_at", "received_at", "cancelled_at"),
        "quantity": _INT},
    "entity.p2p_supplier": _text("supplier", "name"),
    "entity.p2p_supply_contract": _text(
        "supplier", "sku", "currency", "valid_from", "valid_to"),
}  # fmt: skip
"""The datasets that the projection reads, with the columns of each."""

WHEN_OBSERVED = {"entity.warehouse_replenishment": {"cancelled_at"}}
"""Columns that SOSE leaves out of an export in which no record has a value for
them.  They are read as NULL.  Any other column that is not there is an error."""

STATUS = {
    "picked_up": "PICKED_UP",
    "hub_arrival": "IN_TRANSIT",
    "carrier_handoff": "IN_TRANSIT",
    "hub_departure": "IN_TRANSIT",
    "out_for_delivery": "IN_TRANSIT",
    "delivered": "DELIVERED",
}
"""The status of each kind of reading.  SOSE records no kind for an exception."""

_KINDS = ", ".join(f"'{k}'" for k in STATUS)

REFUSED: dict[str, tuple[str, str]] = {
    "order-without-account": (
        "An order of a visitor who did not sign in has no customer.",
        "SELECT entity_id FROM src.storefront_order WHERE account_id IS NULL"),
    "cancelled-order": (
        "The model has no status of an order, so a cancelled one would count as "
        "a sale.",
        "SELECT entity_id FROM src.storefront_order WHERE state = 'cancelled'"),
    "short-pick": (
        "The carrier delivered units that the warehouse did not have.",
        "SELECT entity_id FROM src.warehouse_stock_pick WHERE units_short > 0"),
    "several-currencies": (
        "The model has no currency, so all amounts must share one.",
        """SELECT string_agg(DISTINCT currency, '/') FROM (
               SELECT currency FROM src.logistics_freight_charge
               UNION ALL SELECT currency FROM src.p2p_supply_contract
           ) HAVING COUNT(DISTINCT currency) > 1"""),
    "cancelled-reorder-without-date": (
        "Until when a cancelled reorder was on order is not known.",
        """SELECT sku FROM src.warehouse_replenishment
           WHERE state = 'cancelled' AND cancelled_at IS NULL"""),
    "unknown-reading": (
        "A kind of reading that the projection does not know.",
        f"""SELECT DISTINCT kind FROM src.logistics_route_reading
            WHERE kind NOT IN ({_KINDS})"""),
}  # fmt: skip
"""Records that the model cannot hold: why, and the query that finds them."""


NOT_SIMULATED: dict[str, str] = {
    "customer-left": "No account is ever closed.",
    "late-event": "A reading is recorded in the order in which it happened.",
    "exception-before-arrival": "A parcel can be delayed, and no reading says so.",
    "stock-dates": "The stock of every warehouse is known at the end of every day.",
    "cause-across-parcels": "The cause of a reading is in the same parcel.",
}
"""Edge cases that no configuration of SOSE 0.14.0 produces, and why."""


class ExportRefused(ValueError):
    """The export is damaged, of another version, or has a record of REFUSED."""


# --------------------------------------------------------------------------
# Reading the export
# --------------------------------------------------------------------------


def _datasets(export: Path) -> dict[str, tuple[Path, set[str]]]:
    """Each dataset with its file and its columns, after checking every hash."""
    top = json.loads((export / MANIFEST).read_text(encoding="utf-8"))
    if (top["kind"], top["manifest_version"]) != (KIND, VERSION):
        raise ExportRefused(f"not a {KIND} of version {VERSION}")
    out: dict[str, tuple[Path, set[str]]] = {}
    for name, digest in top["files"].items():
        path = export / name
        if hashlib.sha256(path.read_bytes()).hexdigest() != digest:
            raise ExportRefused(f"{name} is not the file that the manifest describes")
        if path.name == "manifest.json":
            for d in json.loads(path.read_text(encoding="utf-8"))["datasets"]:
                out[d["name"]] = (
                    path.parent / d["path"],
                    {c["name"] for c in d["columns"]},
                )
    return out


def _table(dataset: str) -> str:
    kind, _, entity = dataset.partition(".")
    return f"src.{entity}" if kind == "entity" else f"src.{entity}_state"


def _load(con: duckdb.DuckDBPyConnection, export: Path) -> None:
    datasets = _datasets(export)
    con.execute("CREATE SCHEMA src")
    for name, columns in READS.items():
        path, declared = datasets.get(name, (None, set()))
        lacking = sorted(set(columns) - declared - WHEN_OBSERVED.get(name, set()))
        if path is None or lacking:
            raise ExportRefused(f"the export has no {name} with {', '.join(lacking)}")
        con.execute(
            f"CREATE TABLE {_table(name)} AS SELECT * FROM read_json("
            "$path, format = 'newline_delimited', columns = $columns)",
            {"path": str(path), "columns": columns},
        )


def _refuse(con: duckdb.DuckDBPyConnection) -> None:
    found = []
    for name, (why, sql) in REFUSED.items():
        if rows := con.execute(sql).fetchall():
            found.append(f"{name} ({len(rows)}, as {rows[0][0]}): {why}")
    if found:
        raise ExportRefused("\n".join(found))


# --------------------------------------------------------------------------
# The tables
# --------------------------------------------------------------------------

_MACROS = (
    # SOSE writes ISO instants with an offset; the model keeps UTC without a zone
    "CREATE MACRO src.utc(t) AS make_timestamp(epoch_us(CAST(t AS TIMESTAMPTZ)))",
    "CREATE MACRO src.money(cents) AS CAST(cents AS DECIMAL(18,2)) / 100",
)

_VIEWS: dict[str, str] = {
    "line": """
        SELECT o.entity_id || '/' || (i - 1) AS id, o.entity_id AS order_id,
               i - 1 AS line, o.account_id, CAST(lines[i]->>0 AS VARCHAR) AS sku,
               CAST(lines[i]->>1 AS INTEGER) AS quantity,
               CAST(lines[i]->>2 AS BIGINT) AS cents,
               src.utc(o.placed_at) AS instant,
               CAST(src.utc(o.promised_delivery_at) AS DATE) AS promised_on
        FROM src.storefront_order o, unnest(range(1, len(o.lines) + 1)) u(i)""",
    "version": """
        SELECT row_number() OVER (ORDER BY a.account_number, r.revision) AS id,
               a.entity_id AS account_id, a.account_number, a.birth_year,
               r.region, r.segment, src.utc(b.entered_at) AS valid_from,
               src.utc(e.entered_at) AS valid_to
        FROM src.storefront_account_revision r
        JOIN src.storefront_account a ON a.entity_id = r.account_id
        JOIN src.storefront_account_revision_state b
          ON b.entity_id = r.entity_id AND b.state = 'effective'
        LEFT JOIN src.storefront_account_revision_state e
          ON e.entity_id = r.entity_id AND e.state = 'superseded'""",
    # One bill for each parcel, shared by its items in proportion to the units.
    # The parts are whole cents and add up to the bill.
    "parcel_line": """
        SELECT d.entity_id || '/' || item.line AS id, d.entity_id AS delivery_id,
               d.storefront_order_id || '/' || item.line AS line_id,
               d.origin_warehouse, d.carrier, src.utc(d.handed_at) AS handed_at,
               src.utc(d.promised_at) AS due_at, item.quantity,
               b.amount_minor * SUM(item.quantity) OVER up
                   // SUM(item.quantity) OVER parcel
               - b.amount_minor * (SUM(item.quantity) OVER up - item.quantity)
                   // SUM(item.quantity) OVER parcel AS cents
        FROM (SELECT *, unnest(items) AS item FROM src.logistics_delivery) d
        LEFT JOIN src.logistics_freight_charge b ON b.delivery_id = d.entity_id
        WINDOW parcel AS (PARTITION BY d.entity_id),
               up AS (PARTITION BY d.entity_id ORDER BY item.line)""",
    # A scan reads a parcel; the model tracks each item, so the scan is one row
    # for each item in the parcel.
    "scan": """
        SELECT r.entity_id || '/' || split_part(p.id, '/', 2) AS id,
               r.causation_id || '/' || split_part(p.id, '/', 2) AS cause_id,
               p.id AS parcel_line, p.due_at, r.carrier, r.kind,
               src.utc(r.observed_at) AS instant, src.utc(s.entered_at) AS loaded_at
        FROM src.logistics_route_reading r
        JOIN src.parcel_line p USING (delivery_id)
        JOIN src.logistics_route_reading_state s
          ON s.entity_id = r.entity_id AND s.state = 'recorded'""",
    # The days that the simulation saw to their end.
    "closed_day": """
        SELECT CAST(range AS DATE) AS day, range + INTERVAL 1 DAY AS closes
        FROM range((SELECT date_trunc('day', MIN(src.utc(created_at)))
                    FROM src.warehouse_stock_position),
                   (SELECT date_trunc('day', instant) FROM src.cut), INTERVAL 1 DAY)""",
}

_STATUS = " ".join(f"WHEN '{kind}' THEN '{status}'" for kind, status in STATUS.items())

TABLES: dict[str, str] = {
    # SOSE names no person: the name says which account it is
    "dim_customer": """
        SELECT id, account_id, 'Customer ' || account_number, region, segment,
               birth_year, valid_from, valid_to, valid_to IS NULL
        FROM src.version""",
    "dim_category": """
        SELECT entity_id, category_key, parent_category_id
        FROM src.storefront_category""",
    "dim_product": """
        SELECT sku_key, sku_key, brand, category_id FROM src.storefront_sku""",
    "dim_carrier": """
        SELECT DISTINCT carrier, carrier FROM (
            SELECT carrier FROM src.logistics_delivery
            UNION ALL SELECT carrier FROM src.logistics_route_reading)""",
    "dim_warehouse": """
        SELECT name, name, country, substitute FROM src.warehouse_network_site""",
    "dim_supplier": "SELECT supplier, name FROM src.p2p_supplier",
    "dim_campaign": """
        SELECT DISTINCT campaign_key, campaign_key, channel
        FROM src.storefront_order_contact""",
    "fact_order_line": """
        SELECT id, order_id, account_id, sku, CAST(instant AS DATE), promised_on, instant,
               quantity, src.money(cents), src.money(quantity * cents)
        FROM src.line""",
    "fact_shipment_line": """
        SELECT p.id, line_id, origin_warehouse, p.carrier,
               CAST(handed_at AS DATE), handed_at, p.due_at, s.instant, quantity,
               src.money(cents)
        FROM src.parcel_line p
        LEFT JOIN src.scan s ON s.parcel_line = p.id AND s.kind = 'delivered'""",
    # A return is a row once the units are back.
    "fact_return_line": """
        SELECT r.entity_id, r.order_id || '/' || r.line, v.id, r.sku,
               CAST(src.utc(s.entered_at) AS DATE), src.utc(s.entered_at),
               r.quantity, src.money(r.refund_due_minor), r.reason
        FROM src.storefront_return_line r
        JOIN src.storefront_return_line_state s
          ON s.entity_id = r.entity_id AND s.state = 'received'
        JOIN src.storefront_order o ON o.entity_id = r.order_id
        LEFT JOIN src.version v ON v.account_id = o.account_id
             AND v.valid_from <= src.utc(s.entered_at)
             AND (v.valid_to IS NULL OR src.utc(s.entered_at) < v.valid_to)""",
    "fact_delivery_event": f"""
        SELECT id, parcel_line,
               LEAD(id) OVER (PARTITION BY parcel_line ORDER BY instant), carrier,
               CASE kind {_STATUS} END, instant <= due_at, instant, loaded_at
        FROM src.scan""",
    # The stock at the end of each day: the opening and the movements since.
    # On order: asked of the suppliers and not received, over every warehouse.
    "fact_inventory_snapshot": """
        SELECT d.day, p.warehouse, p.sku,
               p.opening_on_hand + coalesce((
                   SELECT SUM(m.quantity) FROM src.warehouse_stock_movement m
                   WHERE m.position_id = p.entity_id
                     AND src.utc(m.moved_at) < d.closes), 0),
               coalesce((
                   SELECT SUM(r.quantity) FROM src.warehouse_replenishment r
                   WHERE r.sku = p.sku AND src.utc(r.ordered_at) < d.closes
                     AND coalesce(src.utc(r.received_at) >= d.closes, TRUE)
                     AND coalesce(src.utc(r.cancelled_at) >= d.closes, TRUE)), 0)
        FROM src.closed_day d, src.warehouse_stock_position p""",
    "bridge_product_supplier": """
        SELECT sku, supplier, src.utc(valid_from), src.utc(valid_to)
        FROM src.p2p_supply_contract""",
    # Every contact before the order has the same credit (linear attribution).
    "bridge_order_campaign": """
        SELECT l.id, c.campaign_key,
               COUNT(*) / SUM(COUNT(*)) OVER (PARTITION BY l.id)
        FROM src.line l JOIN src.storefront_order_contact c USING (order_id)
        GROUP BY l.id, c.campaign_key""",
    "bridge_warehouse_route": """
        SELECT origin, destination, hours FROM src.warehouse_network_route""",
    # The cause of the first scan is the hand-over, which is not a scan.
    "bridge_event_cause": """
        SELECT s.cause_id, s.id FROM src.scan s
        WHERE s.cause_id IN (SELECT id FROM src.scan)""",
    # Every day of the months in which something happens.
    "dim_date": """
        SELECT d, strftime(d, '%Y-%m'), year(d) || '-Q' || quarter(d), year(d)
        FROM (SELECT CAST(unnest(generate_series(
                  date_trunc('month', MIN(day)),
                  last_day(MAX(day)), INTERVAL 1 DAY)) AS DATE) AS d
              FROM (SELECT unnest([ordered_on, promised_on]) AS day
                    FROM fact_order_line
                    UNION ALL SELECT shipped_on FROM fact_shipment_line
                    UNION ALL SELECT returned_on FROM fact_return_line
                    UNION ALL SELECT snapshot_date FROM fact_inventory_snapshot))""",
}
"""The query of each table, over the records of the export."""


def project(export: Path) -> duckdb.DuckDBPyConnection:
    """A new in-memory database with the tables of the model, from *export*."""
    con = duckdb.connect()
    try:
        _load(con, export)
        _refuse(con)
        cut = json.loads((export / MANIFEST).read_text(encoding="utf-8"))["cut"]
        for statement in (*_MACROS, *model.ddl()):
            con.execute(statement)
        con.execute("CREATE TABLE src.cut AS SELECT src.utc(?) AS instant",
                    [cut["logical_time"]])  # fmt: skip
        for name, sql in _VIEWS.items():
            con.execute(f"CREATE TABLE src.{name} AS {sql}")
        for table, sql in TABLES.items():
            con.execute(f"INSERT INTO {table} {sql}")
        con.execute("DROP SCHEMA src CASCADE")
    except BaseException:
        con.close()
        raise
    return con


def summary(con: duckdb.DuckDBPyConnection) -> dict[str, Any]:
    """The rows of each table, the rules broken and the situations not found."""
    count = "SELECT COUNT(*) FROM "
    return {
        "rows": {t: con.execute(count + t).fetchone()[0] for t in model.TABLES},  # type: ignore[index]
        "violations": contract.violations(con),
        "situations not found": missing(con),
    }


if __name__ == "__main__":
    with project(Path(sys.argv[1])) as database:
        print(json.dumps(summary(database), indent=2))
