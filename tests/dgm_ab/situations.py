"""Which edge cases of the contract a database contains (AB-04, #204).

``contract.py`` finds rows that are wrong.  It does not see that a situation is
missing: a dataset in which no parcel is late is valid, and useless for a
question about late parcels.  Each query here returns the rows that show one case
of :data:`~tests.dgm_ab.edge_data.EDGE_CASES`, in any database.
"""

from __future__ import annotations

import duckdb

_QUARTER = "year({0}) || '-' || quarter({0})"

SITUATIONS: dict[str, str] = {
    "several-lines": """
        SELECT order_number FROM fact_order_line GROUP BY 1 HAVING COUNT(*) > 1""",
    "split-line": """
        SELECT order_line_id FROM fact_shipment_line GROUP BY 1 HAVING COUNT(*) > 1""",
    "never-shipped": """
        SELECT order_line_id FROM fact_order_line
        ANTI JOIN fact_shipment_line USING (order_line_id)""",
    "shipped-in-part": """
        SELECT order_line_id FROM fact_order_line o
        JOIN fact_shipment_line s USING (order_line_id)
        GROUP BY order_line_id, o.quantity HAVING SUM(s.quantity) < o.quantity""",
    "partial-return": """
        SELECT order_line_id FROM fact_return_line GROUP BY 1 HAVING COUNT(*) > 1""",
    "no-return-in-period": f"""
        WITH r AS (SELECT DISTINCT c.customer_id,
                          {_QUARTER.format("returned_at")} AS period
                   FROM fact_return_line JOIN dim_customer c
                   USING (customer_version_id))
        SELECT a.customer_id FROM (SELECT DISTINCT customer_id FROM r) a,
                                  (SELECT DISTINCT period FROM r) p
        ANTI JOIN r ON r.customer_id = a.customer_id AND r.period = p.period""",
    "return-without-sale": f"""
        SELECT DISTINCT c.customer_id FROM fact_return_line r
        JOIN dim_customer c USING (customer_version_id)
        WHERE NOT EXISTS (
            SELECT 1 FROM fact_order_line o WHERE o.customer_id = c.customer_id
            AND {_QUARTER.format("o.ordered_at")}
              = {_QUARTER.format("r.returned_at")})""",
    "region-change": """
        SELECT o.order_line_id FROM fact_order_line o
        JOIN dim_customer was ON was.customer_id = o.customer_id
             AND was.valid_from <= o.ordered_at AND o.ordered_at < was.valid_to
        JOIN dim_customer now ON now.customer_id = o.customer_id AND now.is_current
        WHERE now.region <> was.region""",
    "segment-change": """
        SELECT o.order_line_id FROM fact_order_line o
        JOIN dim_customer new ON new.customer_id = o.customer_id
             AND new.valid_from = o.ordered_at
        JOIN dim_customer old ON old.customer_id = o.customer_id
             AND old.valid_to = o.ordered_at
        WHERE new.segment <> old.segment""",
    "customer-left": """
        SELECT customer_id FROM dim_customer GROUP BY 1
        HAVING NOT bool_or(is_current)""",
    "customer-without-orders": """
        SELECT DISTINCT customer_id FROM dim_customer
        ANTI JOIN fact_order_line USING (customer_id)""",
    "ragged-hierarchy": """
        WITH RECURSIVE tree(category_id, depth) AS (
            SELECT category_id, 0 FROM dim_category WHERE parent_id IS NULL
            UNION ALL SELECT c.category_id, depth + 1 FROM dim_category c
            JOIN tree ON c.parent_id = tree.category_id
        ), sold AS (
            SELECT DISTINCT product_id, depth FROM fact_order_line
            JOIN dim_product USING (product_id) JOIN tree USING (category_id)
        ) SELECT product_id FROM sold
        WHERE (SELECT COUNT(DISTINCT depth) FROM sold) > 1""",
    "late-event": """
        SELECT DISTINCT a.event_id FROM fact_delivery_event a
        JOIN fact_delivery_event b USING (shipment_line_id)
        WHERE a.occurred_at < b.occurred_at AND a.loaded_at > b.loaded_at""",
    "exception-before-arrival": """
        SELECT DISTINCT shipment_line_id FROM fact_delivery_event
        JOIN fact_shipment_line USING (shipment_line_id)
        WHERE status = 'EXCEPTION' AND occurred_at < delivered_at""",
    "not-arrived": """
        SELECT shipment_line_id FROM fact_shipment_line
        WHERE delivered_at IS NULL
          AND due_at < (SELECT MAX(occurred_at) FROM fact_delivery_event)""",
    "unknown-freight": """
        SELECT order_number FROM fact_order_line
        JOIN fact_shipment_line USING (order_line_id) GROUP BY 1
        HAVING COUNT(freight_cost) > 0 AND COUNT(*) > COUNT(freight_cost)""",
    "stock-dates": """
        WITH last AS (
            SELECT strftime(snapshot_date, '%Y-%m') AS month, warehouse_id,
                   product_id, MAX(snapshot_date) AS day
            FROM fact_inventory_snapshot GROUP BY ALL
        ) SELECT month || '/' || product_id FROM last GROUP BY month, product_id
        HAVING COUNT(DISTINCT day) > 1""",
    "network-stock": """
        SELECT snapshot_date || '/' || product_id FROM fact_inventory_snapshot
        WHERE network_on_order > 0 GROUP BY snapshot_date, product_id
        HAVING COUNT(*) > 1""",
    "shared-credit": """
        SELECT order_line_id FROM bridge_order_campaign GROUP BY 1
        HAVING COUNT(*) > 1""",
    "open-contract": """
        SELECT a.product_id FROM bridge_product_supplier a
        JOIN bridge_product_supplier b ON b.product_id = a.product_id
             AND b.supplier_id <> a.supplier_id AND b.valid_from = a.valid_to
        WHERE EXISTS (SELECT 1 FROM bridge_product_supplier
                      WHERE valid_from IS NULL AND valid_to IS NULL)""",
    "mutual-backup": """
        SELECT a.warehouse_id FROM dim_warehouse a
        JOIN dim_warehouse b ON b.warehouse_id = a.backup_id
        WHERE b.backup_id = a.warehouse_id""",
    "cause-across-parcels": """
        SELECT k.cause_id || '/' || k.effect_id FROM bridge_event_cause k
        JOIN fact_delivery_event c ON c.event_id = k.cause_id
        JOIN fact_delivery_event e ON e.event_id = k.effect_id
        WHERE c.shipment_line_id <> e.shipment_line_id""",
    "tied-revenue": """
        SELECT revenue FROM fact_order_line GROUP BY 1 HAVING COUNT(*) > 1""",
    "exact-money": """
        SELECT order_line_id FROM fact_order_line
        WHERE CAST(quantity AS DOUBLE) * CAST(unit_price AS DOUBLE)
              <> CAST(revenue AS DOUBLE)""",
}


def found(con: duckdb.DuckDBPyConnection) -> dict[str, int]:
    """How many rows of *con* show each case."""
    return {n: len(con.execute(sql).fetchall()) for n, sql in SITUATIONS.items()}


def missing(con: duckdb.DuckDBPyConnection) -> list[str]:
    """The cases of which *con* has no row."""
    return [name for name, rows in found(con).items() if not rows]
