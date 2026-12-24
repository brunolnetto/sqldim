"""A small shop written by hand, where every row is there for a reason (#203).

:func:`shop` is a new database that satisfies the whole contract.
:data:`EDGE_CASES` says what the data is there to show, with a query and an
answer worked out by hand.  :data:`INVALID` holds the data that must be refused:
each one is a change to a private copy of the shop, so it never reaches the
valid rows.

The queries are plain SQL.  They are not the cases of the benchmark (#206), and
the large dataset is #204.
"""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
from typing import Any

import duckdb

from tests.dgm_ab import model

ROWS: dict[str, str] = {
    "dim_customer": """
        (1, 'C1', 'Ana',  'North', 'home',     1990, '2023-01-01', '2024-03-01', FALSE),
        (2, 'C1', 'Ana',  'South', 'home',     1990, '2024-03-01', NULL,         TRUE),
        (3, 'C2', 'Ben',  'North', 'home',     1985, '2023-01-01',
                                                     '2024-05-10 09:00', FALSE),
        (4, 'C2', 'Ben',  'North', 'business', 1985, '2024-05-10 09:00', NULL,   TRUE),
        (5, 'C3', 'Cleo', 'South', 'business', NULL, '2023-01-01', NULL,         TRUE),
        (6, 'C4', 'Dan',  'North', 'home',     2001, '2024-02-01', NULL,         TRUE),
        (7, 'C5', 'Eva',  'South', 'home',     1978, '2023-01-01', NULL,         TRUE),
        (8, 'C6', 'Fay',  'North', 'home',     1969, '2023-01-01', '2024-04-01', FALSE)
    """,
    "dim_category": """
        ('K1', 'All', NULL), ('K2', 'Shoes', 'K1'), ('K3', 'Boots', 'K2'),
        ('K4', 'Hiking boots', 'K3'), ('K5', 'Bags', 'K1')
    """,
    "dim_product": """
        ('P1', 'Trail boot', 'Acme', 'K4'), ('P2', 'Sneaker', 'Acme', 'K2'),
        ('P3', 'Tote', 'Bora', 'K5'), ('P4', 'Gift wrap', 'Bora', NULL)
    """,
    "dim_supplier": "('F1', 'One'), ('F2', 'Two'), ('F3', 'Three')",
    "bridge_product_supplier": """
        ('P1', 'F1', '2023-01-01', '2024-04-01'), ('P1', 'F2', '2024-04-01', NULL),
        ('P2', 'F1', NULL, NULL), ('P2', 'F3', '2024-01-01', '2024-03-01')
    """,
    "dim_carrier": "('T1', 'Fast'), ('T2', 'Far')",
    "dim_campaign": "('G1', 'Winter', 'mail'), ('G2', 'Shoes', 'web')",
    "dim_warehouse": """
        ('W1', 'Main', 'BR', 'W2'), ('W2', 'Port', 'BR', 'W1'),
        ('W3', 'Hill', 'BR', NULL), ('W4', 'Coast', 'UY', NULL)
    """,
    "bridge_warehouse_route": """
        ('W1', 'W2', 4.0), ('W1', 'W3', 1.5), ('W2', 'W4', 1.0), ('W3', 'W4', 2.0)
    """,
    "fact_order_line": """
        ('L1', 'O1', 'C1', 'P1', '2024-02-10', '2024-02-20', '2024-02-10 10:00',
            3, 89.90, 269.70),
        ('L2', 'O1', 'C1', 'P4', '2024-02-10', '2024-02-20', '2024-02-10 10:00',
            3, 0.10, 0.30),
        ('L3', 'O2', 'C2', 'P2', '2024-05-10', '2024-05-17', '2024-05-10 09:00',
            2, 45.50, 91.00),
        ('L4', 'O3', 'C3', 'P1', '2024-05-20', NULL, '2024-05-20 14:00',
            1, 89.90, 89.90),
        ('L5', 'O4', 'C5', 'P2', '2024-03-20', '2024-03-27', '2024-03-20 16:00',
            2, 45.50, 91.00),
        ('L6', 'O5', 'C6', 'P3', '2024-02-01', '2024-02-08', '2024-02-01 11:00',
            1, 30.00, 30.00),
        ('L7', 'O6', 'C1', 'P2', '2024-05-02', '2024-05-09', '2024-05-02 08:00',
            1, 45.50, 45.50),
        ('L8', 'O7', 'C3', 'P3', '2024-06-03', '2024-06-10', '2024-06-03 17:00',
            2, 30.00, 60.00)
    """,
    "bridge_order_campaign": "('L1', 'G1', 0.7), ('L1', 'G2', 0.3), ('L3', 'G2', 1.0)",
    "fact_shipment_line": """
        ('S1', 'L1', 'W1', 'T1', '2024-02-11', '2024-02-11 09:00', '2024-02-16',
            '2024-02-13 15:00', 2, 12.50),
        ('S2', 'L1', 'W2', 'T1', '2024-02-12', '2024-02-12 09:00', '2024-02-17',
            '2024-02-18 11:00', 1, NULL),
        ('S3', 'L2', 'W1', 'T1', '2024-02-11', '2024-02-11 09:00', '2024-02-16',
            '2024-02-13 15:00', 3, 0.20),
        ('S4', 'L3', 'W1', 'T2', '2024-05-11', '2024-05-11 09:00', '2024-05-15',
            '2024-05-14 10:00', 2, 9.90),
        ('S5', 'L5', 'W3', 'T2', '2024-03-21', '2024-03-21 09:00', '2024-03-26',
            '2024-03-25 12:00', 2, 9.90),
        ('S6', 'L6', 'W1', 'T1', '2024-02-02', '2024-02-02 09:00', '2024-02-06',
            '2024-02-05 12:00', 1, 5.00),
        ('S7', 'L7', 'W2', 'T1', '2024-05-03', '2024-05-03 09:00', '2024-05-08',
            NULL, 1, 7.00),
        ('S8', 'L8', 'W1', 'T2', '2024-06-04', '2024-06-04 09:00', '2024-06-09',
            NULL, 1, 5.00)
    """,
    "fact_delivery_event": """
        ('E1',  'S1', 'E2',  'T1', 'PICKED_UP',  TRUE,
            '2024-02-11 09:00', '2024-02-11 09:05'),
        ('E2',  'S1', 'E3',  'T1', 'IN_TRANSIT', TRUE,
            '2024-02-12 08:00', '2024-02-12 08:05'),
        ('E3',  'S1', NULL,  'T1', 'DELIVERED',  TRUE,
            '2024-02-13 15:00', '2024-02-13 15:05'),
        ('E4',  'S2', 'E5',  'T1', 'PICKED_UP',  TRUE,
            '2024-02-12 09:00', '2024-02-12 09:05'),
        ('E5',  'S2', 'E6',  'T1', 'EXCEPTION',  TRUE,
            '2024-02-14 18:00', '2024-02-19 07:00'),
        ('E6',  'S2', 'E7',  'T2', 'IN_TRANSIT', TRUE,
            '2024-02-16 08:00', '2024-02-16 08:05'),
        ('E7',  'S2', NULL,  'T2', 'DELIVERED',  FALSE,
            '2024-02-18 11:00', '2024-02-18 11:05'),
        ('E8',  'S3', 'E9',  'T1', 'PICKED_UP',  TRUE,
            '2024-02-11 09:00', '2024-02-11 09:05'),
        ('E9',  'S3', NULL,  'T1', 'DELIVERED',  TRUE,
            '2024-02-13 15:00', '2024-02-13 15:05'),
        ('E10', 'S4', 'E11', 'T2', 'PICKED_UP',  TRUE,
            '2024-05-11 09:00', '2024-05-11 09:05'),
        ('E11', 'S4', 'E12', 'T2', 'EXCEPTION',  TRUE,
            '2024-05-12 10:00', '2024-05-12 10:05'),
        ('E12', 'S4', NULL,  'T2', 'DELIVERED',  TRUE,
            '2024-05-14 10:00', '2024-05-14 10:05'),
        ('E13', 'S5', 'E14', 'T2', 'PICKED_UP',  TRUE,
            '2024-03-21 09:00', '2024-03-21 09:05'),
        ('E14', 'S5', NULL,  'T2', 'DELIVERED',  TRUE,
            '2024-03-25 12:00', '2024-03-25 12:05'),
        ('E15', 'S6', 'E16', 'T1', 'PICKED_UP',  TRUE,
            '2024-02-02 09:00', '2024-02-02 09:05'),
        ('E16', 'S6', NULL,  'T1', 'DELIVERED',  TRUE,
            '2024-02-05 12:00', '2024-02-05 12:05'),
        ('E17', 'S7', 'E18', 'T1', 'PICKED_UP',  TRUE,
            '2024-05-03 09:00', '2024-05-03 09:05'),
        ('E18', 'S7', NULL,  'T1', 'EXCEPTION',  TRUE,
            '2024-05-04 12:00', '2024-05-04 12:05'),
        ('E19', 'S8', NULL,  'T2', 'PICKED_UP',  TRUE,
            '2024-06-04 09:00', '2024-06-04 09:05')
    """,
    "bridge_event_cause": "('E5', 'E7'), ('E18', 'E11'), ('E11', 'E12')",
    "fact_return_line": """
        ('R1', 'L1', 1, 'P1', '2024-02-25', '2024-02-25 10:00', 1, 89.90, 'size'),
        ('R2', 'L1', 2, 'P1', '2024-04-05', '2024-04-05 10:00', 1, 80.00, NULL),
        ('R3', 'L5', 7, 'P2', '2024-04-10', '2024-04-10 10:00', 2, 91.00, 'colour'),
        ('R4', 'L6', 8, 'P3', '2024-02-15', '2024-02-15 10:00', 1, 30.00, 'broken')
    """,
    "fact_inventory_snapshot": """
        ('2024-04-30', 'W1', 'P1', 10, 40), ('2024-04-30', 'W2', 'P1', 4, 40),
        ('2024-04-30', 'W1', 'P2', 20, 0),
        ('2024-05-15', 'W2', 'P1', 5, 40),
        ('2024-05-31', 'W1', 'P1', 8, 25), ('2024-05-31', 'W1', 'P2', 0, 60)
    """,
}
"""The rows of every table but the calendar, which is all of 2024."""

_CALENDAR = """
    INSERT INTO dim_date
    SELECT d, strftime(d, '%Y-%m'), year(d) || '-Q' || quarter(d), year(d)
    FROM (SELECT CAST(range AS DATE) AS d
          FROM range(DATE '2024-01-01', DATE '2025-01-01', INTERVAL 1 DAY))
"""


def shop() -> duckdb.DuckDBPyConnection:
    """A new in-memory database with the valid rows, shared with nobody."""
    con = duckdb.connect()
    for statement in model.ddl():
        con.execute(statement)
    con.execute(_CALENDAR)
    for table, rows in ROWS.items():
        con.execute(f"INSERT INTO {table} VALUES {rows}")
    return con


# --------------------------------------------------------------------------
# Edge cases
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class EdgeCase:
    slug: str
    title: str
    data: str
    """The rows that show it, as ``table:key``."""
    rule: str
    """What a correct answer respects."""
    spec: tuple[str, ...]
    needs: tuple[tuple[str, str], ...]
    """The situations of the capability matrix that it serves."""
    question: str
    sql: str
    answer: tuple[tuple[Any, ...], ...]
    mistake: str
    """A plausible query that ignores the rule.  Its answer must be another."""


def _m(text: str) -> Decimal:
    return Decimal(text)


_IN_FORCE = """c.valid_from <= o.ordered_at
        AND (c.valid_to IS NULL OR o.ordered_at < c.valid_to)"""
_Q2 = "BETWEEN DATE '2024-04-01' AND DATE '2024-06-30'"
_ANCESTORS = """WITH RECURSIVE up(category_id, ancestor) AS (
        SELECT category_id, category_id FROM dim_category
        UNION ALL
        SELECT up.category_id, k.parent_id FROM up
        JOIN dim_category k ON k.category_id = up.ancestor
        WHERE k.parent_id IS NOT NULL)"""

EDGE_CASES: tuple[EdgeCase, ...] = (
    EdgeCase(
        "several-lines", "An order with several lines",
        "fact_order_line:L1 fact_order_line:L2",
        "The grain is the line. The order number groups lines, it does not count them.",
        ("2.4",), (("DIS-RULES", "degenerate"),),
        "How many orders are there?",
        "SELECT COUNT(DISTINCT order_number) FROM fact_order_line",
        ((7,),),
        "SELECT COUNT(*) FROM fact_order_line",
    ),
    EdgeCase(
        "split-line", "A line split into two parcels",
        "fact_order_line:L1 fact_shipment_line:S1 fact_shipment_line:S2",
        "A line reached through two parcels counts once.",
        ("5.2.2",), (("SEM-FANOUT", "sum-entities"), ("SEM-FANOUT", "count-entities"),
                     ("SEM-DRILL-ACROSS", "two-grains")),
        "What is the revenue of the lines that were shipped?",
        """SELECT SUM(revenue) FROM fact_order_line o WHERE EXISTS (
            SELECT 1 FROM fact_shipment_line s
            WHERE s.order_line_id = o.order_line_id)""",
        ((_m("587.50"),),),
        "SELECT SUM(revenue) FROM fact_order_line "
        "JOIN fact_shipment_line USING (order_line_id)",
    ),
    EdgeCase(
        "never-shipped", "A line that was never shipped",
        "fact_order_line:L4",
        "The line stays in the answer, with no parcel.",
        ("4.1",), (("SEM-NULL", "is-null"),),
        "Which lines have no parcel?",
        """SELECT order_line_id FROM fact_order_line
        LEFT JOIN fact_shipment_line s USING (order_line_id)
        WHERE s.shipment_line_id IS NULL""",
        (("L4",),),
        """SELECT order_line_id FROM fact_order_line
        JOIN fact_shipment_line s USING (order_line_id)
        WHERE s.shipment_line_id IS NULL""",
    ),
    EdgeCase(
        "shipped-in-part", "A line of which only some units were shipped",
        "fact_order_line:L8 fact_shipment_line:S8",
        "Units ordered and units shipped are two measures at two grains.",
        ("5.2.2",), (("SEM-DRILL-ACROSS", "two-grains"),),
        "Which lines still have units to ship, and how many?",
        """SELECT order_line_id, o.quantity - CAST(coalesce(SUM(s.quantity), 0) AS INT)
        FROM fact_order_line o LEFT JOIN fact_shipment_line s USING (order_line_id)
        GROUP BY order_line_id, o.quantity
        HAVING o.quantity > coalesce(SUM(s.quantity), 0) ORDER BY 1""",
        (("L4", 1), ("L8", 1)),
        """SELECT order_line_id, quantity FROM fact_order_line
        ANTI JOIN fact_shipment_line USING (order_line_id) ORDER BY 1""",
    ),
    EdgeCase(
        "partial-return", "A line returned in part, and in two steps",
        "fact_order_line:L1 fact_return_line:R1 fact_return_line:R2",
        "A return takes back some units. The refund is not the revenue of the line.",
        ("5.2.2",), (("SEM-DRILL-ACROSS", "aligned"),),
        "How much was refunded, by product?",
        """SELECT product_id, CAST(SUM(quantity) AS INT), SUM(refund)
        FROM fact_return_line GROUP BY 1 ORDER BY 1""",
        (("P1", 2, _m("169.90")), ("P2", 2, _m("91.00")), ("P3", 1, _m("30.00"))),
        """SELECT r.product_id, CAST(SUM(o.quantity) AS INT), SUM(o.revenue)
        FROM fact_return_line r JOIN fact_order_line o USING (order_line_id)
        GROUP BY 1 ORDER BY 1""",
    ),
    EdgeCase(
        "no-return-in-period", "Customers with no return in the period",
        "dim_customer:5 dim_customer:8 fact_return_line:R4",
        "Someone whose return is outside the period counts as having none in it, "
        "like someone who never returned anything.",
        ("4.1",), (("SEM-PATHPRED", "not-exists"),),
        "Which customers returned nothing in the second quarter of 2024?",
        f"""SELECT DISTINCT customer_id FROM dim_customer c WHERE NOT EXISTS (
            SELECT 1 FROM fact_return_line r JOIN dim_customer v
            USING (customer_version_id)
            WHERE v.customer_id = c.customer_id AND r.returned_on {_Q2}) ORDER BY 1""",
        (("C2",), ("C3",), ("C4",), ("C6",)),
        """SELECT DISTINCT customer_id FROM dim_customer c WHERE NOT EXISTS (
            SELECT 1 FROM fact_return_line r JOIN dim_customer v
            USING (customer_version_id)
            WHERE v.customer_id = c.customer_id) ORDER BY 1""",
    ),
    EdgeCase(
        "return-without-sale", "A customer with a return and no sale in the period",
        "dim_customer:7 fact_order_line:L5 fact_return_line:R3",
        "The customer stays in the answer: the count of sales is 0 and their sum "
        "is NULL (DA4).",
        ("5.2.2",), (("SEM-DRILL-ACROSS", "absent-branch"),
                     ("SEM-DRILL-ACROSS", "ratio-by-zero")),
        "What did each customer buy and return in the second quarter of 2024?",
        f"""SELECT customer_id, coalesce(n, 0), bought, refunded FROM (
            SELECT customer_id, COUNT(*) AS n, SUM(revenue) AS bought
            FROM fact_order_line WHERE ordered_on {_Q2} GROUP BY 1
        ) FULL JOIN (
            SELECT customer_id, SUM(refund) AS refunded FROM fact_return_line
            JOIN dim_customer USING (customer_version_id)
            WHERE returned_on {_Q2} GROUP BY 1
        ) USING (customer_id) ORDER BY 1""",
        (("C1", 1, _m("45.50"), _m("80.00")), ("C2", 1, _m("91.00"), None),
         ("C3", 2, _m("149.90"), None), ("C5", 0, None, _m("91.00"))),
        f"""SELECT o.customer_id, COUNT(*), SUM(revenue), SUM(refund)
        FROM fact_order_line o LEFT JOIN fact_return_line r USING (order_line_id)
        WHERE ordered_on {_Q2} GROUP BY 1 ORDER BY 1""",
    ),
    EdgeCase(
        "region-change", "A customer who moved to another region",
        "dim_customer:1 dim_customer:2 fact_order_line:L1 fact_order_line:L7",
        "AS_WAS reads the version in force at the order, not the current one.",
        ("2.4",), (("SEM-SCD", "as-was-entity-key"), ("SEM-SCD", "as-is-entity-key")),
        "What is the revenue by the region of the customer at the time?",
        f"""SELECT c.region, SUM(o.revenue) FROM fact_order_line o
        JOIN dim_customer c ON c.customer_id = o.customer_id AND {_IN_FORCE}
        GROUP BY 1 ORDER BY 1""",
        (("North", _m("391.00")), ("South", _m("286.40"))),
        """SELECT c.region, SUM(o.revenue) FROM fact_order_line o
        JOIN dim_customer c ON c.customer_id = o.customer_id AND c.is_current
        GROUP BY 1 ORDER BY 1""",
    ),
    EdgeCase(
        "segment-change", "An order at the instant a customer changes segment",
        "dim_customer:3 dim_customer:4 fact_order_line:L3",
        "The start of a version is included and its end is not, so the order belongs "
        "to the new version, and to one only.",
        ("2.4",), (("SEM-VALIDITY", "start-inclusive"),),
        "In which segment was customer C2 when ordering?",
        f"""SELECT o.order_line_id, c.segment FROM fact_order_line o
        JOIN dim_customer c ON c.customer_id = o.customer_id AND {_IN_FORCE}
        WHERE o.customer_id = 'C2'""",
        (("L3", "business"),),
        """SELECT o.order_line_id, c.segment FROM fact_order_line o
        JOIN dim_customer c ON c.customer_id = o.customer_id
        AND o.ordered_at BETWEEN c.valid_from AND coalesce(c.valid_to, 'infinity')
        WHERE o.customer_id = 'C2' ORDER BY 2""",
    ),
    EdgeCase(
        "customer-left", "A customer with no current version",
        "dim_customer:8 fact_order_line:L6",
        "At an instant after the end there is no version to read. What happens to "
        "the row is a policy that the question states (LAX or STRICT).",
        ("2.4",), (("SEM-VALIDITY", "missing-lax"), ("SEM-VALIDITY", "missing-strict"),
                     ("SEM-VALIDITY", "missing-unstated")),
        "Which lines have a customer without a version on 2024-06-30?",
        """SELECT order_line_id FROM fact_order_line o WHERE NOT EXISTS (
            SELECT 1 FROM dim_customer c WHERE c.customer_id = o.customer_id
            AND c.valid_from <= TIMESTAMP '2024-06-30'
            AND (c.valid_to IS NULL OR TIMESTAMP '2024-06-30' < c.valid_to))""",
        (("L6",),),
        "SELECT order_line_id FROM fact_order_line "
        "ANTI JOIN dim_customer USING (customer_id)",
    ),
    EdgeCase(
        "customer-without-orders", "A customer who never ordered",
        "dim_customer:6",
        "FORALL needs a witness: “every order is large” is false for someone with "
        "no order.",
        ("4.1",), (("SEM-PATHPRED", "no-witness"), ("SEM-PATHPRED", "forall")),
        "Which customers have only lines of 60.00 or more?",
        """SELECT customer_id FROM fact_order_line GROUP BY 1
        HAVING MIN(revenue) >= 60 ORDER BY 1""",
        (("C2",), ("C3",), ("C5",)),
        """SELECT DISTINCT customer_id FROM dim_customer c WHERE NOT EXISTS (
            SELECT 1 FROM fact_order_line o
            WHERE o.customer_id = c.customer_id AND o.revenue < 60) ORDER BY 1""",
    ),
    EdgeCase(
        "ragged-hierarchy", "Categories of different depths",
        "dim_category:K1 dim_category:K4 dim_category:K5 dim_product:P1 dim_product:P2",
        "A sale counts once under each ancestor of its category, at any depth.",
        ("3.2",), (("SEM-REPEAT", "ancestors"), ("SEM-REPEAT", "roll-up")),
        "What is the revenue of each category, with those below it?",
        f"""{_ANCESTORS} SELECT ancestor, SUM(revenue) FROM fact_order_line
        JOIN dim_product USING (product_id) JOIN up USING (category_id)
        GROUP BY 1 ORDER BY 1""",
        (("K1", _m("677.10")), ("K2", _m("587.10")), ("K3", _m("359.60")),
         ("K4", _m("359.60")), ("K5", _m("90.00"))),
        """SELECT category_id, SUM(revenue) FROM fact_order_line
        JOIN dim_product USING (product_id) WHERE category_id IS NOT NULL
        GROUP BY 1 ORDER BY 1""",
    ),
    EdgeCase(
        "late-event", "A scan that is loaded after later scans",
        "fact_delivery_event:E5 fact_delivery_event:E6 fact_delivery_event:E7",
        "The order of events is that of `occurred_at`. `loaded_at` only says when "
        "the row arrived.",
        ("2.4", "3.2"), (("SEM-TEMPORAL-MODE", "next"),
                         ("SEM-TEMPORAL-MODE", "previously")),
        "In which order was parcel S2 scanned?",
        """SELECT string_agg(status, ' ' ORDER BY occurred_at)
        FROM fact_delivery_event WHERE shipment_line_id = 'S2'""",
        (("PICKED_UP EXCEPTION IN_TRANSIT DELIVERED",),),
        """SELECT string_agg(status, ' ' ORDER BY loaded_at)
        FROM fact_delivery_event WHERE shipment_line_id = 'S2'""",
    ),
    EdgeCase(
        "exception-before-arrival", "A parcel with an exception that still arrived",
        "fact_shipment_line:S2 fact_shipment_line:S4 fact_shipment_line:S7",
        "“Before the arrival” needs an arrival. A parcel that is still on its way "
        "does not qualify.",
        ("3.2",), (("SEM-ORDERING", "event-before-event"),
                   ("SEM-TEMPORAL-MODE", "exists-eventually")),
        "Which parcels had an exception before they arrived?",
        """SELECT DISTINCT shipment_line_id FROM fact_shipment_line s
        JOIN fact_delivery_event e USING (shipment_line_id)
        WHERE e.status = 'EXCEPTION' AND e.occurred_at < s.delivered_at ORDER BY 1""",
        (("S2",), ("S4",)),
        """SELECT DISTINCT shipment_line_id FROM fact_delivery_event
        WHERE status = 'EXCEPTION' ORDER BY 1""",
    ),
    EdgeCase(
        "not-arrived", "A parcel past its deadline that has not arrived",
        "fact_shipment_line:S7 fact_shipment_line:S8",
        "NULL is “not yet”. A comparison with it is unknown, so the instant of the "
        "question decides whether the parcel is late.",
        ("4.1",), (("SEM-NULL", "comparison-unknown"),
                   ("SEM-MONITOR", "deadline-expired")),
        "Which parcels were late on 2024-06-05?",
        """SELECT shipment_line_id FROM fact_shipment_line
        WHERE coalesce(delivered_at, TIMESTAMP '2024-06-05') > due_at ORDER BY 1""",
        (("S2",), ("S7",)),
        "SELECT shipment_line_id FROM fact_shipment_line WHERE delivered_at > due_at",
    ),
    EdgeCase(
        "unknown-freight", "A cost that is not known yet",
        "fact_shipment_line:S2",
        "An unknown cost is not 0. An average leaves it out.",
        ("4.1",), (("SEM-NULL", "comparison-unknown"),),
        "What is the average freight of the parcels of order O1?",
        """SELECT CAST(AVG(freight_cost) AS DECIMAL(12,2)) FROM fact_shipment_line
        JOIN fact_order_line USING (order_line_id) WHERE order_number = 'O1'""",
        ((_m("6.35"),),),
        """SELECT CAST(AVG(coalesce(freight_cost, 0)) AS DECIMAL(12,2))
        FROM fact_shipment_line JOIN fact_order_line USING (order_line_id)
        WHERE order_number = 'O1'""",
    ),
    EdgeCase(
        "stock-dates", "Warehouses counted on different days",
        "fact_inventory_snapshot:2024-05-15/W2/P1 "
        "fact_inventory_snapshot:2024-05-31/W1/P1",
        "The closing stock is the last count of each warehouse, and a level is "
        "never summed over days.",
        ("2.4", "4.2"), (("SEM-CLOSING-VALUE", "latest"),
                         ("SEM-ADDITIVITY", "sum-across-time")),
        "What is the closing stock of each product in May 2024?",
        """SELECT product_id, CAST(SUM(on_hand) AS INT) FROM (
            SELECT product_id, arg_max(on_hand, snapshot_date) AS on_hand
            FROM fact_inventory_snapshot
            WHERE strftime(snapshot_date, '%Y-%m') = '2024-05'
            GROUP BY product_id, warehouse_id
        ) GROUP BY 1 ORDER BY 1""",
        (("P1", 13), ("P2", 0)),
        """SELECT product_id, CAST(SUM(on_hand) AS INT) FROM fact_inventory_snapshot
        WHERE snapshot_date = DATE '2024-05-31' GROUP BY 1 ORDER BY 1""",
    ),
    EdgeCase(
        "network-stock", "A figure of the network repeated on each warehouse",
        "fact_inventory_snapshot:2024-04-30/W1/P1 "
        "fact_inventory_snapshot:2024-04-30/W2/P1",
        "`network_on_order` is one number per product and day.",
        ("2.4",), (("SEM-ADDITIVITY", "sum-across-entity"),),
        "How many units of P1 were on order on 2024-04-30?",
        """SELECT MAX(network_on_order) FROM fact_inventory_snapshot
        WHERE product_id = 'P1' AND snapshot_date = DATE '2024-04-30'""",
        ((40,),),
        """SELECT CAST(SUM(network_on_order) AS INT) FROM fact_inventory_snapshot
        WHERE product_id = 'P1' AND snapshot_date = DATE '2024-04-30'""",
    ),
    EdgeCase(
        "shared-credit", "A line whose credit two campaigns share",
        "bridge_order_campaign:L1/G1 bridge_order_campaign:L1/G2",
        "The weights of a line add up to 1, so the credit adds up to the revenue.",
        ("2.4",), (("SEM-ALLOCATION", "weighted-sum"),),
        "What revenue does each campaign get?",
        """SELECT campaign_id, CAST(SUM(revenue * weight) AS DECIMAL(12,2))
        FROM fact_order_line JOIN bridge_order_campaign USING (order_line_id)
        GROUP BY 1 ORDER BY 1""",
        (("G1", _m("188.79")), ("G2", _m("171.91"))),
        """SELECT campaign_id, SUM(revenue) FROM fact_order_line
        JOIN bridge_order_campaign USING (order_line_id) GROUP BY 1 ORDER BY 1""",
    ),
    EdgeCase(
        "open-contract", "Supply contracts that meet, and one with no bounds",
        "bridge_product_supplier:P1/F1/2023-01-01 "
        "bridge_product_supplier:P1/F2/2024-04-01 bridge_product_supplier:P2/F1/",
        "A NULL bound is open. A contract is not valid at the instant it ends.",
        ("2.6",), (("SEM-VALIDITY", "open-bound"), ("SEM-VALIDITY", "end-exclusive")),
        "Who supplies each product on 2024-04-01?",
        """SELECT product_id, supplier_id FROM bridge_product_supplier
        WHERE (valid_from IS NULL OR valid_from <= TIMESTAMP '2024-04-01')
          AND (valid_to IS NULL OR TIMESTAMP '2024-04-01' < valid_to) ORDER BY 1, 2""",
        (("P1", "F2"), ("P2", "F1")),
        """SELECT product_id, supplier_id FROM bridge_product_supplier
        WHERE valid_from <= TIMESTAMP '2024-04-01'
          AND (valid_to IS NULL OR TIMESTAMP '2024-04-01' <= valid_to) ORDER BY 1, 2""",
    ),
    EdgeCase(
        "mutual-backup", "Two warehouses that back each other up",
        "dim_warehouse:W1 dim_warehouse:W2",
        "The cycle is valid data. A path under SIMPLE ends before it comes back to "
        "a warehouse.",
        ("3.2",), (("SEM-REPEAT", "cycle-simple"),),
        "Which warehouses can take over from W1, directly or not?",
        """WITH RECURSIVE b(node, seen) AS (
            SELECT backup_id, ['W1', backup_id] FROM dim_warehouse
            WHERE warehouse_id = 'W1'
            UNION ALL
            SELECT w.backup_id, list_append(seen, w.backup_id) FROM b
            JOIN dim_warehouse w ON w.warehouse_id = b.node
            WHERE NOT list_contains(seen, w.backup_id)
        ) SELECT node FROM b""",
        (("W2",),),
        """WITH RECURSIVE b(node) AS (
            SELECT backup_id FROM dim_warehouse WHERE warehouse_id = 'W1'
            UNION
            SELECT w.backup_id FROM b JOIN dim_warehouse w ON w.warehouse_id = b.node
        ) SELECT node FROM b ORDER BY 1""",
    ),
    EdgeCase(
        "cause-across-parcels", "An exception that led to one in another parcel",
        "bridge_event_cause:E18/E11 bridge_event_cause:E11/E12",
        "A cause is declared. What came before in the same parcel is not a cause.",
        ("2.4",), (("SEM-SIGNATURE", "prefix"), ("SEM-INVARIANTS", "causal-cycle")),
        "What led to the arrival E12, directly or not?",
        """WITH RECURSIVE k(node) AS (
            SELECT cause_id FROM bridge_event_cause WHERE effect_id = 'E12'
            UNION
            SELECT c.cause_id FROM k JOIN bridge_event_cause c ON c.effect_id = k.node
        ) SELECT node FROM k ORDER BY 1""",
        (("E11",), ("E18",)),
        """SELECT event_id FROM fact_delivery_event
        WHERE shipment_line_id = 'S4' AND occurred_at < TIMESTAMP '2024-05-14 10:00'
        ORDER BY 1""",
    ),
    EdgeCase(
        "tied-revenue", "Two lines with the same revenue",
        "fact_order_line:L3 fact_order_line:L5",
        "Tied rows share a rank, and RANK leaves a gap after them.",
        ("5.2.3",), (("SEM-RANKING", "rank-ties"),),
        "How do the lines of 60.00 or more rank by revenue?",
        """SELECT order_line_id, CAST(RANK() OVER (ORDER BY revenue DESC) AS INT)
        FROM fact_order_line WHERE revenue >= 60 ORDER BY 2, 1""",
        (("L1", 1), ("L3", 2), ("L5", 2), ("L4", 4), ("L8", 5)),
        """SELECT order_line_id, CAST(DENSE_RANK() OVER (ORDER BY revenue DESC) AS INT)
        FROM fact_order_line WHERE revenue >= 60 ORDER BY 2, 1""",
    ),
    EdgeCase(
        "exact-money", "An amount that binary numbers cannot hold",
        "fact_order_line:L2",
        "Money is exact: 3 × 0.10 is 0.30. In binary floating point it is not.",
        ("4.2",), (("SEM-AGGREGATE", "sum-by-attribute"),),
        "Which lines have a revenue of quantity × price?",
        """SELECT CAST(COUNT(*) AS INT) FROM fact_order_line
        WHERE revenue = quantity * unit_price""",
        ((8,),),
        """SELECT CAST(COUNT(*) AS INT) FROM fact_order_line
        WHERE CAST(revenue AS DOUBLE) = quantity * CAST(unit_price AS DOUBLE)""",
    ),
)  # fmt: skip


# --------------------------------------------------------------------------
# Data that must be refused
# --------------------------------------------------------------------------


@dataclass(frozen=True)
class Invalid:
    text: str
    change: str
    """One statement, run on a private copy of the shop."""
    breaks: frozenset[str]
    """Exactly the rules of the contract that the result breaks."""
    need: tuple[str, str] | None = None
    """The situation of the capability matrix that needs this data."""


def _bad(
    text: str, change: str, breaks: str, need: tuple[str, str] | None = None
) -> Invalid:
    return Invalid(text, change, frozenset(breaks.split()), need)


def _set(table: str, key: str, change: str) -> str:
    return f"UPDATE {table} SET {change} WHERE {key}"


INVALID: dict[str, Invalid] = {
    "money-as-double": _bad(
        "Revenue stored in binary floating point",
        "ALTER TABLE fact_order_line ALTER revenue TYPE DOUBLE", "schema"),
    "missing-column": _bad(
        "Scans without their load time",
        "ALTER TABLE fact_delivery_event DROP COLUMN loaded_at", "schema"),
    "empty-version": _bad(
        "A last version that ends when it starts",
        _set("dim_customer", "customer_version_id = 6",
             "valid_to = valid_from, is_current = FALSE"), "version-interval"),
    "version-overlap": _bad(
        "Two versions of one customer in force at once",
        _set("dim_customer", "customer_version_id = 1", "valid_to = '2024-03-15'"),
        "version-chain", ("SEM-INVARIANTS", "version-overlap")),
    "version-gap": _bad(
        "A customer with no version for two weeks",
        _set("dim_customer", "customer_version_id = 1", "valid_to = '2024-02-28'"),
        "version-chain"),
    "version-without-change": _bad(
        "A new version that changes nothing",
        _set("dim_customer", "customer_version_id = 2", "region = 'North'"),
        "version-changes"),
    "renamed-version": _bad(
        "A name that changes between versions",
        _set("dim_customer", "customer_version_id = 2", "name = 'Anna'"),
        "version-changes"),
    "shared-surrogate": _bad(
        "One version key for two customers",
        _set("dim_customer", "customer_version_id = 6", "customer_version_id = 5"),
        "unique:dim_customer", ("SEM-INVARIANTS", "dangling-surrogate")),
    "wrong-current-flag": _bad(
        "A closed version marked as current",
        _set("dim_customer", "customer_version_id = 8", "is_current = TRUE"),
        "current-flag"),
    "wrong-quarter": _bad(
        "A day in the wrong quarter",
        _set("dim_date", "date_id = '2024-04-01'", "quarter = '2024-Q1'"),
        "calendar-attributes"),
    "missing-day": _bad(
        "A calendar without one day, on which nothing happened",
        "DELETE FROM dim_date WHERE date_id = '2024-08-15'", "calendar-complete"),
    "category-cycle": _bad(
        "A category under one of its own descendants",
        _set("dim_category", "category_id = 'K1'", "parent_id = 'K4'"),
        "category-tree"),
    "own-backup": _bad(
        "A warehouse that is its own backup",
        _set("dim_warehouse", "warehouse_id = 'W3'", "backup_id = 'W3'"),
        "backup-is-another"),
    "backwards-contract": _bad(
        "A contract that ends before it starts",
        _set("bridge_product_supplier", "supplier_id = 'F3'",
             "valid_to = '2023-06-01'"), "contract-interval"),
    "contract-twice": _bad(
        "Two contracts at once with one supplier",
        "INSERT INTO bridge_product_supplier VALUES "
        "('P1', 'F2', '2024-06-01', '2024-07-01')", "contract-overlap"),
    "credit-over-one": _bad(
        "Campaign weights that add up to 1.1",
        _set("bridge_order_campaign", "campaign_id = 'G1'", "weight = 0.8"),
        "credit-adds-up"),
    "negative-credit": _bad(
        "Weights that add up to 1 with a negative one",
        _set("bridge_order_campaign", "order_line_id = 'L1'",
             "weight = CASE campaign_id WHEN 'G1' THEN 1.5 ELSE -0.5 END"),
        "credit-adds-up"),
    "leg-to-itself": _bad(
        "A route from a warehouse to itself",
        "INSERT INTO bridge_warehouse_route VALUES ('W4', 'W4', 1.0)", "route-leg"),
    "product-twice": _bad(
        "One product on two lines of an order",
        "INSERT INTO fact_order_line SELECT * REPLACE ('L9' AS order_line_id) "
        "FROM fact_order_line WHERE order_line_id = 'L4'", "order-line-grain"),
    "order-of-two-customers": _bad(
        "An order whose lines have two customers",
        _set("fact_order_line", "order_line_id = 'L2'", "customer_id = 'C2'"),
        "one-purchase"),
    "wrong-revenue": _bad(
        "A revenue that is one cent off",
        _set("fact_order_line", "order_line_id = 'L4'", "revenue = 89.91"), "revenue"),
    "order-after-leaving": _bad(
        "An order by a customer who had left",
        "INSERT INTO fact_order_line VALUES ('L9', 'O9', 'C6', 'P2', '2024-05-01', "
        "NULL, '2024-05-01 10:00', 1, 45.50, 45.50)", "known-customer"),
    "early-promise": _bad(
        "A delivery promised for the day before the order",
        _set("fact_order_line", "order_line_id = 'L3'", "promised_on = '2024-05-09'"),
        "promise"),
    "another-day": _bad(
        "A return filed under the next day",
        _set("fact_return_line", "return_line_id = 'R3'", "returned_on = '2024-04-11'"),
        "same-day"),
    "negative-stock": _bad(
        "A negative count",
        _set("fact_inventory_snapshot", "on_hand = 5", "on_hand = -5"), "amounts"),
    "too-many-shipped": _bad(
        "More units shipped than ordered",
        _set("fact_shipment_line", "shipment_line_id = 'S8'", "quantity = 3"),
        "shipped-units"),
    "due-before-dispatch": _bad(
        "A parcel that is due before it leaves",
        _set("fact_shipment_line", "shipment_line_id = 'S8'", "due_at = '2024-06-04'"),
        "parcel-times on-time"),
    "too-many-returned": _bad(
        "More units returned than had arrived",
        _set("fact_return_line", "return_line_id = 'R4'", "quantity = 2"),
        "returned-units"),
    "return-before-arrival": _bad(
        "A return of a parcel that is still on its way",
        "INSERT INTO fact_return_line VALUES ('R9', 'L7', 2, 'P2', '2024-05-20', "
        "'2024-05-20 10:00', 1, 45.50, NULL)", "returned-units"),
    "refund-over-price": _bad(
        "A refund larger than the price",
        _set("fact_return_line", "return_line_id = 'R2'", "refund = 90.00"),
        "refund-limit"),
    "return-of-another-product": _bad(
        "A return whose product is not that of its line",
        _set("fact_return_line", "return_line_id = 'R4'", "product_id = 'P2'"),
        "return-line"),
    "outdated-version": _bad(
        "A return that stores a version no longer in force",
        _set("fact_return_line", "return_line_id = 'R2'", "customer_version_id = 1"),
        "return-version"),
    "unknown-status": _bad(
        "A status that the model does not declare",
        _set("fact_delivery_event", "event_id = 'E2'", "status = 'LOST'"),
        "status", ("SEM-INVARIANTS", "bad-value")),
    "scan-before-dispatch": _bad(
        "A scan before the parcel leaves",
        _set("fact_delivery_event", "event_id = 'E19'",
             "occurred_at = '2024-06-03 20:00'"), "scan-times"),
    "sequence-by-load": _bad(
        "A sequence that follows the load time",
        "UPDATE fact_delivery_event SET next_event_id = n.id FROM (VALUES "
        "('E4', 'E6'), ('E5', NULL), ('E6', 'E7'), ('E7', 'E5')) n(event, id) "
        "WHERE event_id = n.event", "next-scan"),
    "arrival-without-scan": _bad(
        "A parcel marked as delivered with no such scan",
        _set("fact_shipment_line", "shipment_line_id = 'S8'",
             "delivered_at = '2024-06-06 10:00'"), "arrival"),
    "wrong-on-time": _bad(
        "A late arrival marked as on time",
        _set("fact_delivery_event", "event_id = 'E7'", "on_time = TRUE"), "on-time"),
    "loaded-before-event": _bad(
        "A scan loaded before it happened",
        _set("fact_delivery_event", "event_id = 'E19'", "loaded_at = '2024-06-01'"),
        "load-after-event"),
    "late-cause": _bad(
        "A cause that happens after its effect",
        "INSERT INTO bridge_event_cause VALUES ('E10', 'E17')", "cause-first"),
    "causal-cycle": _bad(
        "Two scans at one instant that cause each other",
        "INSERT INTO bridge_event_cause VALUES ('E1', 'E8'), ('E8', 'E1')",
        "causal-order", ("SEM-INVARIANTS", "causal-cycle")),
    "two-network-figures": _bad(
        "Two values of a figure that belongs to the network",
        _set("fact_inventory_snapshot", "snapshot_date = '2024-04-30' "
             "AND warehouse_id = 'W2'", "network_on_order = 41"), "network-figure"),
}  # fmt: skip


def broken(name: str) -> duckdb.DuckDBPyConnection:
    """A new database with one invalid change, shared with nobody."""
    con = shop()
    con.execute(INVALID[name].change)
    return con
