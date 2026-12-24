"""The contract of the DGM-AB data (AB-03, #203).

``model.py`` says which columns exist.  This module says what the rows must
satisfy: which columns can be NULL and what NULL means there, what each time
column measures, which columns identify a row, and the rules between rows.

A rule is one SQL query that returns the rows that break it, so a dataset is
valid when :func:`violations` is empty.  Nothing here calls the runtime under
evaluation: the queries are plain SQL over the tables.
"""

from __future__ import annotations

import textwrap
from dataclasses import dataclass

import duckdb

from tests.dgm_ab import model

NULLS: dict[str, str] = {
    "dim_customer.birth_year": "the customer did not say",
    "dim_customer.valid_to": "the version is still in force",
    "dim_product.category_id": "the product is not filed under any category",
    "dim_category.parent_id": "the category is at the top",
    "dim_warehouse.backup_id": "no warehouse takes over",
    "fact_order_line.promised_on": "no day was promised",
    "fact_shipment_line.delivered_at": "the parcel has not arrived",
    "fact_shipment_line.freight_cost": "the carrier has not sent the invoice; "
    "it is not a cost of 0",
    "fact_return_line.reason": "the customer gave no reason",
    "fact_delivery_event.next_event_id": "it is the last scan so far",
    "bridge_product_supplier.valid_from": "the contract is older than the records",
    "bridge_product_supplier.valid_to": "the contract has no end",
}
"""Every column that can be NULL, with what NULL means.  No other column can."""

EVENT, VALID, LOAD, PLAN, DAY = "event", "validity", "load", "plan", "day"
TIME_ROLES = {
    EVENT: "when something happened in the shop",
    VALID: "from when, and until when, a row is true: the start is included and "
    "the end is not",
    LOAD: "when the row reached the database. It says nothing about the shop",
    PLAN: "when something is expected to happen",
    DAY: "a day of the calendar",
}
TIMES: dict[str, str] = {
    "dim_customer.valid_from": VALID,
    "dim_customer.valid_to": VALID,
    "bridge_product_supplier.valid_from": VALID,
    "bridge_product_supplier.valid_to": VALID,
    "dim_date.date_id": DAY,
    "fact_order_line.ordered_at": EVENT,
    "fact_order_line.ordered_on": EVENT,
    "fact_order_line.promised_on": PLAN,
    "fact_shipment_line.shipped_at": EVENT,
    "fact_shipment_line.shipped_on": EVENT,
    "fact_shipment_line.due_at": PLAN,
    "fact_shipment_line.delivered_at": EVENT,
    "fact_return_line.returned_at": EVENT,
    "fact_return_line.returned_on": EVENT,
    "fact_delivery_event.occurred_at": EVENT,
    "fact_delivery_event.loaded_at": LOAD,
    "fact_inventory_snapshot.snapshot_date": EVENT,
}
"""What each date or timestamp measures."""

GRAINS: dict[str, tuple[str, ...]] = {
    "dim_customer": ("customer_version_id",),
    "dim_product": ("product_id",),
    "dim_category": ("category_id",),
    "dim_date": ("date_id",),
    "dim_carrier": ("carrier_id",),
    "dim_warehouse": ("warehouse_id",),
    "dim_supplier": ("supplier_id",),
    "dim_campaign": ("campaign_id",),
    "fact_order_line": ("order_line_id",),
    "fact_shipment_line": ("shipment_line_id",),
    "fact_return_line": ("return_line_id",),
    "fact_delivery_event": ("event_id",),
    "fact_inventory_snapshot": ("snapshot_date", "warehouse_id", "product_id"),
    "bridge_product_supplier": ("product_id", "supplier_id", "valid_from"),
    "bridge_order_campaign": ("order_line_id", "campaign_id"),
    "bridge_warehouse_route": ("from_id", "to_id"),
    "bridge_event_cause": ("cause_id", "effect_id"),
}
"""The columns that identify a row of each table."""


@dataclass(frozen=True)
class Rule:
    name: str
    text: str
    sql: str
    """Returns one row, with one text column, for each place that breaks it."""


# --------------------------------------------------------------------------
# Rules that follow from the declarations above
# --------------------------------------------------------------------------


def _not_null() -> list[Rule]:
    return [
        Rule(
            f"not-null:{table}.{c.name}",
            f"`{table}.{c.name}` has a value",
            f"SELECT '{table}' FROM {table} WHERE {c.name} IS NULL",
        )
        for table, columns in model.TABLES.items()
        for c in columns
        if f"{table}.{c.name}" not in NULLS
    ]


def _unique() -> list[Rule]:
    return [
        Rule(
            f"unique:{table}",
            f"{', '.join(f'`{k}`' for k in key)} identifies a row of `{table}`",
            f"SELECT concat_ws('/', {', '.join(key)}) FROM {table} "
            f"GROUP BY {', '.join(key)} HAVING COUNT(*) > 1",
        )
        for table, key in GRAINS.items()
    ]


def _references() -> list[Rule]:
    out = []
    for table, columns in model.TABLES.items():
        for c in columns:
            _, arrow, target = c.role.partition("→ ")
            if not arrow:
                continue
            other, key = target.split(".")
            out.append(
                Rule(
                    f"reference:{table}.{c.name}",
                    f"`{table}.{c.name}` is in `{target}`",
                    f"SELECT CAST(t.{c.name} AS VARCHAR) FROM {table} t "
                    f"WHERE t.{c.name} IS NOT NULL AND NOT EXISTS "
                    f"(SELECT 1 FROM {other} o WHERE o.{key} = t.{c.name})",
                )
            )
    return out


# --------------------------------------------------------------------------
# Rules of the shop
# --------------------------------------------------------------------------


def _r(name: str, text: str, sql: str) -> Rule:
    return Rule(name, text, textwrap.dedent(sql).strip())


_STATUSES = ", ".join(f"'{s}'" for s in model.STATUSES)

SHOP: tuple[Rule, ...] = (
    # -- customers -----------------------------------------------------------
    _r("version-interval", "A version of a customer starts before it ends.", """
        SELECT customer_id FROM dim_customer WHERE valid_from >= valid_to"""),
    _r("version-chain", "A version of a customer ends at the instant the next one "
       "starts: no overlap and no gap.", """
        SELECT customer_id FROM (
            SELECT customer_id, valid_to, LEAD(valid_from) OVER w AS next_from
            FROM dim_customer WINDOW w AS (PARTITION BY customer_id ORDER BY valid_from)
        ) WHERE next_from IS NOT NULL AND valid_to IS DISTINCT FROM next_from"""),
    _r("version-changes", "Two versions in a row differ in region or segment, and "
       "in nothing else.", """
        SELECT customer_id FROM (
            SELECT customer_id,
                   (region, segment) AS versioned, (name, birth_year) AS fixed,
                   LEAD((region, segment)) OVER w AS next_versioned,
                   LEAD((name, birth_year)) OVER w AS next_fixed,
                   LEAD(customer_id) OVER w AS follower
            FROM dim_customer WINDOW w AS (PARTITION BY customer_id ORDER BY valid_from)
        ) WHERE follower IS NOT NULL AND (versioned IS NOT DISTINCT FROM next_versioned
                                          OR fixed IS DISTINCT FROM next_fixed)"""),
    _r("current-flag", "`is_current` is true exactly when `valid_to` is NULL.", """
        SELECT customer_id FROM dim_customer
        WHERE is_current IS DISTINCT FROM (valid_to IS NULL)"""),
    # -- other dimensions and bridges ----------------------------------------
    _r("calendar-attributes", "Month, quarter and year are those of the day.", """
        SELECT CAST(date_id AS VARCHAR) FROM dim_date
        WHERE month <> strftime(date_id, '%Y-%m') OR year <> year(date_id)
           OR quarter <> year(date_id) || '-Q' || quarter(date_id)"""),
    _r("calendar-complete", "The calendar has every day between its first and its "
       "last.", """
        SELECT CAST(date_id AS VARCHAR) FROM (
            SELECT date_id, LEAD(date_id) OVER (ORDER BY date_id) AS next_day
            FROM dim_date
        ) WHERE next_day > date_id + 1"""),
    _r("category-tree", "No category is above itself.", """
        WITH RECURSIVE up(start, node) AS (
            SELECT category_id, parent_id FROM dim_category
            UNION
            SELECT up.start, c.parent_id FROM up JOIN dim_category c
            ON c.category_id = up.node
        ) SELECT start FROM up WHERE start = node"""),
    _r("backup-is-another", "A warehouse is not its own backup. Two can back each "
       "other up.", """
        SELECT warehouse_id FROM dim_warehouse WHERE backup_id = warehouse_id"""),
    _r("contract-interval", "A supply contract starts before it ends.", """
        SELECT product_id || '/' || supplier_id FROM bridge_product_supplier
        WHERE valid_from >= valid_to"""),
    _r("contract-overlap", "Two contracts of one product with one supplier do not "
       "overlap.", """
        WITH c AS (
            SELECT product_id, supplier_id, row_number() OVER () AS n,
                   coalesce(valid_from, '-infinity'::TIMESTAMP) AS a,
                   coalesce(valid_to, 'infinity'::TIMESTAMP) AS b
            FROM bridge_product_supplier
        ) SELECT x.product_id || '/' || x.supplier_id
        FROM c x JOIN c y USING (product_id, supplier_id)
        WHERE x.n < y.n AND x.a < y.b AND y.a < x.b"""),
    _r("credit-adds-up", "The campaign weights of a line are positive and add up "
       "to 1.", """
        SELECT order_line_id FROM bridge_order_campaign GROUP BY order_line_id
        HAVING MIN(weight) <= 0 OR abs(SUM(weight) - 1) > 1e-9"""),
    _r("route-leg", "A leg joins two different warehouses and takes time.", """
        SELECT from_id || '/' || to_id FROM bridge_warehouse_route
        WHERE from_id = to_id OR hours <= 0"""),
    # -- orders --------------------------------------------------------------
    _r("order-line-grain", "A product appears once in an order.", """
        SELECT order_number || '/' || product_id FROM fact_order_line
        GROUP BY order_number, product_id HAVING COUNT(*) > 1"""),
    _r("one-purchase", "The lines of an order have one customer and one instant.", """
        SELECT order_number FROM fact_order_line GROUP BY order_number
        HAVING COUNT(DISTINCT (customer_id, ordered_at)) > 1"""),
    _r("revenue", "`revenue` is `quantity` × `unit_price`, to the cent.", """
        SELECT order_line_id FROM fact_order_line
        WHERE revenue <> quantity * unit_price"""),
    _r("known-customer", "A customer has a version in force when ordering.", """
        SELECT order_line_id FROM fact_order_line o WHERE NOT EXISTS (
            SELECT 1 FROM dim_customer c WHERE c.customer_id = o.customer_id
            AND c.valid_from <= o.ordered_at
            AND (c.valid_to IS NULL OR o.ordered_at < c.valid_to))"""),
    _r("promise", "The day promised is not before the order.", """
        SELECT order_line_id FROM fact_order_line WHERE promised_on < ordered_on"""),
    _r("same-day", "The day of an order, a parcel or a return is the day, in UTC, of "
       "its instant.", """
        SELECT order_line_id FROM fact_order_line
        WHERE ordered_on <> CAST(ordered_at AS DATE)
        UNION ALL SELECT shipment_line_id FROM fact_shipment_line
        WHERE shipped_on <> CAST(shipped_at AS DATE)
        UNION ALL SELECT return_line_id FROM fact_return_line
        WHERE returned_on <> CAST(returned_at AS DATE)"""),
    _r("amounts", "Quantities are positive. Prices, costs, refunds and stock are "
       "not negative.", """
        SELECT order_line_id FROM fact_order_line WHERE quantity <= 0 OR unit_price < 0
        UNION ALL SELECT shipment_line_id FROM fact_shipment_line
        WHERE quantity <= 0 OR freight_cost < 0
        UNION ALL SELECT return_line_id FROM fact_return_line
        WHERE quantity <= 0 OR refund < 0
        UNION ALL SELECT concat_ws('/', snapshot_date, warehouse_id, product_id)
        FROM fact_inventory_snapshot WHERE on_hand < 0 OR network_on_order < 0"""),
    # -- parcels -------------------------------------------------------------
    _r("shipped-units", "The parcels of a line carry no more units than were "
       "ordered.", """
        SELECT o.order_line_id FROM fact_order_line o
        JOIN fact_shipment_line s USING (order_line_id)
        GROUP BY o.order_line_id, o.quantity HAVING SUM(s.quantity) > o.quantity"""),
    _r("parcel-times", "A parcel leaves after the order. It is due, and arrives, "
       "after it leaves.", """
        SELECT s.shipment_line_id FROM fact_shipment_line s
        JOIN fact_order_line o USING (order_line_id)
        WHERE s.shipped_at < o.ordered_at OR s.due_at <= s.shipped_at
           OR s.delivered_at <= s.shipped_at"""),
    # -- returns -------------------------------------------------------------
    _r("returned-units", "At every return, the units returned so far do not exceed "
       "the units that had arrived.", """
        SELECT r.return_line_id FROM fact_return_line r
        WHERE (SELECT SUM(b.quantity) FROM fact_return_line b
               WHERE b.order_line_id = r.order_line_id
                 AND b.returned_at <= r.returned_at)
            > (SELECT coalesce(SUM(s.quantity), 0) FROM fact_shipment_line s
               WHERE s.order_line_id = r.order_line_id
                 AND s.delivered_at <= r.returned_at)"""),
    _r("refund-limit", "A refund is not more than the price of the units.", """
        SELECT r.return_line_id FROM fact_return_line r
        JOIN fact_order_line o USING (order_line_id)
        WHERE r.refund > r.quantity * o.unit_price"""),
    _r("return-line", "A return has the product and the customer of its line.", """
        SELECT r.return_line_id FROM fact_return_line r
        JOIN fact_order_line o USING (order_line_id)
        JOIN dim_customer c USING (customer_version_id)
        WHERE r.product_id <> o.product_id OR c.customer_id <> o.customer_id"""),
    _r("return-version", "A return stores the version in force when it "
       "happened.", """
        SELECT r.return_line_id FROM fact_return_line r
        JOIN dim_customer c USING (customer_version_id)
        WHERE r.returned_at < c.valid_from OR r.returned_at >= c.valid_to"""),
    # -- scans ---------------------------------------------------------------
    _r("status", "The status of a scan is one that the model declares.", f"""
        SELECT event_id FROM fact_delivery_event WHERE status NOT IN ({_STATUSES})"""),
    _r("scan-times", "Two scans of a parcel have different instants, and none is "
       "before the parcel leaves.", """
        SELECT s.shipment_line_id FROM fact_delivery_event e
        JOIN fact_shipment_line s USING (shipment_line_id)
        WHERE e.occurred_at < s.shipped_at
        UNION ALL SELECT shipment_line_id FROM fact_delivery_event
        GROUP BY shipment_line_id, occurred_at HAVING COUNT(*) > 1"""),
    _r("next-scan", "`next_event_id` is the next scan of the same parcel by event "
       "time, never by load time.", """
        SELECT event_id FROM (
            SELECT event_id, next_event_id, LEAD(event_id) OVER (
                PARTITION BY shipment_line_id ORDER BY occurred_at) AS following
            FROM fact_delivery_event
        ) WHERE next_event_id IS DISTINCT FROM following"""),
    _r("arrival", "A parcel has `delivered_at` exactly when it has one DELIVERED "
       "scan, at the same instant, and no scan after it.", """
        SELECT s.shipment_line_id FROM fact_shipment_line s
        LEFT JOIN fact_delivery_event e USING (shipment_line_id)
        GROUP BY s.shipment_line_id, s.delivered_at
        HAVING COUNT(*) FILTER (e.status = 'DELIVERED')
               <> CAST(s.delivered_at IS NOT NULL AS INTEGER)
            OR MAX(e.occurred_at) FILTER (e.status = 'DELIVERED') <> s.delivered_at
            OR MAX(e.occurred_at) > s.delivered_at"""),
    _r("on-time", "A scan is on time when it is not after the deadline of the "
       "parcel.", """
        SELECT e.event_id FROM fact_delivery_event e
        JOIN fact_shipment_line s USING (shipment_line_id)
        WHERE e.on_time <> (e.occurred_at <= s.due_at)"""),
    _r("load-after-event", "A scan is loaded after it happens.", """
        SELECT event_id FROM fact_delivery_event WHERE loaded_at < occurred_at"""),
    _r("cause-first", "A cause is not after its effect.", """
        SELECT k.cause_id || '/' || k.effect_id FROM bridge_event_cause k
        JOIN fact_delivery_event c ON c.event_id = k.cause_id
        JOIN fact_delivery_event e ON e.event_id = k.effect_id
        WHERE c.occurred_at > e.occurred_at"""),
    _r("causal-order", "No scan is, through any chain, a cause of itself.", """
        WITH RECURSIVE reach(start, node) AS (
            SELECT cause_id, effect_id FROM bridge_event_cause
            UNION
            SELECT r.start, k.effect_id FROM reach r
            JOIN bridge_event_cause k ON k.cause_id = r.node
        ) SELECT start FROM reach WHERE start = node"""),
    # -- stock ---------------------------------------------------------------
    _r("network-figure", "`network_on_order` is the same on every row of one product "
       "and day.", """
        SELECT snapshot_date || '/' || product_id FROM fact_inventory_snapshot
        GROUP BY snapshot_date, product_id
        HAVING COUNT(DISTINCT network_on_order) > 1"""),
)  # fmt: skip

RULES: tuple[Rule, ...] = (*_not_null(), *_unique(), *_references(), *SHOP)

SCHEMA = "schema"
"""The name under which :func:`violations` reports a wrong table or column."""


def schema_problems(con: duckdb.DuckDBPyConnection) -> list[str]:
    """Tables and columns that are missing, extra or of another type."""
    got: dict[str, list[tuple[str, str]]] = {}
    for table, column, kind in con.execute(
        "SELECT table_name, column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'main' ORDER BY table_name, ordinal_position"
    ).fetchall():
        got.setdefault(table, []).append((column, kind))
    want = {t: [(c.name, c.type) for c in cols] for t, cols in model.TABLES.items()}
    return [
        f"{t}: {sorted(set(want.get(t, [])) ^ set(got.get(t, []))) or 'column order'}"
        for t in sorted(want.keys() | got.keys())
        if want.get(t) != got.get(t)
    ]


def violations(con: duckdb.DuckDBPyConnection) -> dict[str, list[str]]:
    """The rules that the data in *con* breaks, each with the places.

    A wrong schema is reported alone: the rules read columns that may not exist.
    """
    if problems := schema_problems(con):
        return {SCHEMA: problems}
    found = {r.name: [str(w) for (w,) in con.execute(r.sql).fetchall()] for r in RULES}
    return {name: sorted(set(places)) for name, places in found.items() if places}
