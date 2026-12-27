"""The corpora: complete, reproducible and independent of the runtime (#205, #206)."""

from __future__ import annotations

import ast
import re
from pathlib import Path
from typing import Any

import pytest

from tests.dgm_ab import corpus, dis_cases, fixtures, oracle, sem_cases, space
from tests.dgm_ab.capabilities import CAPABILITIES, case_problems
from tests.dgm_ab.matching import matches
from tests.dgm_ab.schema import Case, Column, Empty, Successful

CORPORA = {track: corpus.load(track) for track in corpus.CASES}
CASE = {c.id: c for cases in CORPORA.values() for c in cases}
TRACKS = pytest.mark.parametrize("track", CORPORA)


def _number(case: Case) -> int:
    return int(case.id.rsplit("-", 1)[1])


# --------------------------------------------------------------------------
# The file
# --------------------------------------------------------------------------


@TRACKS
def test_the_file_is_what_the_definitions_give(track: str) -> None:
    """``PYTHONPATH=. python -m tests.dgm_ab.corpus --write``"""
    assert corpus.dumps(corpus.build(track)) == corpus.path(track).read_text("utf-8")


@TRACKS
def test_every_need_has_one_case(track: str) -> None:
    cases = CORPORA[track]
    needs = [(c.id, n.slug) for c in CAPABILITIES if c.track == track for n in c.needs]
    assert sorted((c.capability, c.need) for c in cases) == sorted(needs)
    # a need added later takes the next number, wherever the matrix lists it
    assert [_number(c) for c in cases] == list(range(1, len(needs) + 1))


def test_every_case_says_what_the_matrix_says() -> None:
    assert {c.id: p for c in CASE.values() if (p := case_problems(c))} == {}


@pytest.mark.parametrize(
    ("track", "rules"), [("SEM", sem_cases.RULES), ("DIS", dis_cases.RULES)]
)
def test_a_rejection_names_a_rule_of_the_list(track: str, rules: Any) -> None:
    found = [c.expected for c in CORPORA[track]]
    assert {e.rule for e in found if e.kind == "rejected"} == set(rules)


def test_an_answer_comes_from_the_oracle() -> None:
    for c in CASE.values():
        ruled = c.expected.kind == "rejected"
        assert c.expected_from == ("specification" if ruled else "oracle")


# --------------------------------------------------------------------------
# Independence
# --------------------------------------------------------------------------


def _imports(module: Any) -> set[str]:
    tree = ast.parse(Path(module.__file__).read_text("utf-8"))
    found = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            found |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0
            found.add((node.module or "").split(".")[0])
    return found


def test_the_oracle_and_the_cases_know_no_runtime() -> None:
    """The standard library only; the cases also import the oracle and each other."""
    own = "tests.dgm_ab"
    allowed = {
        oracle: set(),
        space: set(),
        sem_cases: {(own, "oracle as o"), (f"{own}.oracle", "Row, Shop, compare")},
        dis_cases: {
            (own, "oracle as o"),
            (own, "sem_cases as sem"),
            (own, "space"),
            (f"{own}.oracle", "Shop"),
            (f"{own}.sem_cases", "Answer, Definition"),
            (f"{own}.space", "SHOP, Question"),
        },
    }
    for module, known in allowed.items():
        assert not _imports(module) & {"sqldim", "duckdb", "sqlglot"}
        text = Path(module.__file__).read_text("utf-8")
        assert set(re.findall(r"from (tests\S*) import (.*)", text)) == known


# --------------------------------------------------------------------------
# The rules of the oracle, by hand
# --------------------------------------------------------------------------

CYCLE = [("a", "b"), ("b", "a")]


def test_three_valued_logic() -> None:
    assert oracle.compare(None, "=", None) is None
    assert oracle.compare(1, "<", 2) is True
    assert oracle.negated(None) is None
    assert oracle.exists([None, False]) is False
    assert oracle.exists([None, True]) is True
    assert oracle.forall([True, None]) is False
    assert oracle.forall([]) is False
    assert oracle.forall([], vacuous=True) is True


def test_aggregates_ignore_null_and_are_null_over_nothing() -> None:
    assert oracle.total([1, None, 2]) == 3
    assert oracle.total([None]) is None and oracle.mean([]) is None
    assert oracle.ratio(1, 0) is None and oracle.ratio(None, 2) is None


@pytest.mark.parametrize(
    ("mode", "ends"), [("SIMPLE", "b"), ("TRAIL", "ab"), ("WALK", "aab")]
)
def test_a_cycle_is_left_by_each_path_mode(mode: str, ends: str) -> None:
    found = oracle.instances(CYCLE, "a", 1, 3 if mode == "WALK" else None, mode)
    # SIMPLE repeats no node, TRAIL no edge, and WALK is cut at three hops: b, a, b
    expected = "abb" if mode == "WALK" else ends
    assert sorted(p.end for p in found) == list(expected)


def test_until_is_strong() -> None:
    def low(x: Any) -> Any:
        return oracle.compare(x, "<", 5)

    def nine(x: Any) -> Any:
        return oracle.compare(x, "=", 9)

    assert oracle.until([1, 2, 9], low, nine)
    assert not oracle.until([1, 2], low, nine)  # it never comes
    assert not oracle.until([1, 7, 9], low, nine)


def test_a_tie_leaves_a_gap_in_the_ranks() -> None:
    assert list(oracle.ranks([10, 30, 30, 5])) == [3, 1, 1, 4]


# --------------------------------------------------------------------------
# A second derivation
# --------------------------------------------------------------------------

_AT = (
    "valid_from <= TIMESTAMP '{t}' AND (valid_to IS NULL OR valid_to > TIMESTAMP '{t}')"
)
NOW = f"(SELECT * FROM dim_customer WHERE {_AT.format(t='2024-06-30')})"
MARCH = f"(SELECT * FROM dim_customer WHERE {_AT.format(t='2024-03-31')})"
JANUARY = f"(SELECT * FROM dim_customer WHERE {_AT.format(t='2024-01-01')})"
SOLD = "SELECT SUM(revenue) FROM fact_order_line WHERE ordered_at"

BY_SQL: dict[int, str] = {
    24: """SELECT product_id, SUM(on_hand)::INT FROM fact_inventory_snapshot
        WHERE snapshot_date = '2024-05-31' GROUP BY 1""",
    25: """SELECT product_id, SUM(on_hand)::INT FROM fact_inventory_snapshot
        WHERE snapshot_date = '2024-04-30' GROUP BY 1""",
    26: """SELECT campaign_id, SUM(revenue * weight) FROM fact_order_line
        JOIN bridge_order_campaign USING (order_line_id) GROUP BY 1""",
    33: f"SELECT customer_id, region FROM {NOW}",
    41: f"""SELECT region, SUM(revenue), SUM(parcels)::INT FROM fact_order_line
        JOIN {NOW} USING (customer_id)
        JOIN (SELECT order_line_id, COUNT(*) AS parcels FROM fact_shipment_line
              GROUP BY 1) USING (order_line_id) GROUP BY 1""",
    42: """SELECT DISTINCT x.shipment_line_id FROM fact_delivery_event x
        JOIN fact_delivery_event y USING (shipment_line_id)
        WHERE x.status = 'EXCEPTION' AND y.status = 'DELIVERED'
        AND x.occurred_at < y.occurred_at""",
    43: """SELECT e.event_id FROM fact_delivery_event e
        JOIN fact_delivery_event n ON n.event_id = e.next_event_id
        WHERE n.status = 'EXCEPTION'""",
    45: f"{SOLD} BETWEEN '2024-01-01' AND '2024-05-15'",
    46: f"{SOLD} > '2024-05-11' AND ordered_at <= '2024-06-10'",
    47: f"{SOLD} >= '2024-03-01' AND ordered_at < '2024-06-01'",
    48: f"SELECT customer_id FROM {NOW} ANTI JOIN {JANUARY} USING (customer_id)",
    49: f"""SELECT customer_id, a.region, b.region FROM {JANUARY} a
        JOIN {NOW} b USING (customer_id) WHERE a.region <> b.region""",
    62: f"""SELECT region, SUM(bought), SUM(refunded) FROM {MARCH} c
        LEFT JOIN (SELECT customer_id, SUM(revenue) AS bought
                   FROM fact_order_line GROUP BY 1) USING (customer_id)
        LEFT JOIN (SELECT v.customer_id, SUM(refund) AS refunded
                   FROM fact_return_line JOIN dim_customer v USING (customer_version_id)
                   GROUP BY 1) USING (customer_id) GROUP BY 1""",
    66: f"""SELECT customer_id FROM {MARCH} WHERE customer_id NOT IN (
        SELECT v.customer_id FROM fact_return_line r
        JOIN dim_customer v USING (customer_version_id)
        WHERE r.returned_at >= '2024-04-01')""",
    72: f"""SELECT customer_id FROM {MARCH} WHERE customer_id NOT IN (
        SELECT customer_id FROM fact_order_line WHERE revenue < 60)""",
    91: """SELECT shipment_line_id,
        CASE WHEN delivered_at IS NULL THEN 'UNDETERMINED' ELSE 'SATISFIED' END
        FROM fact_shipment_line""",
    92: """SELECT shipment_line_id, CASE WHEN delivered_at IS NOT NULL THEN 'SATISFIED'
        WHEN due_at < '2024-06-06' THEN 'VIOLATED' ELSE 'UNDETERMINED' END
        FROM fact_shipment_line""",
    112: """SELECT name, SUM(revenue) FROM fact_order_line
        JOIN (SELECT DISTINCT order_line_id, carrier_id FROM fact_shipment_line)
        USING (order_line_id) JOIN dim_carrier USING (carrier_id) GROUP BY 1""",
    113: """SELECT e.event_id FROM fact_delivery_event e
        JOIN fact_delivery_event n ON n.event_id = e.next_event_id
        WHERE n.next_event_id IS NOT NULL""",
    114: """SELECT f.supplier_id, COUNT(b.product_id) FROM dim_supplier f
        LEFT JOIN (SELECT * FROM bridge_product_supplier WHERE
          (valid_from IS NULL OR valid_from <= '2024-02-15')
          AND (valid_to IS NULL OR valid_to > '2024-02-15')) b
        USING (supplier_id) GROUP BY 1""",
    123: """SELECT customer_id, order_line_id, revenue, 1 FROM fact_order_line
        WHERE (customer_id, revenue) IN (
          SELECT (customer_id, MAX(revenue)) FROM fact_order_line GROUP BY customer_id)""",
    124: """SELECT order_line_id, revenue, 1 + (SELECT COUNT(*) FROM fact_order_line x
        WHERE x.revenue > o.revenue) FROM fact_order_line o WHERE revenue >= 60""",
    125: """SELECT product_id, order_line_id, revenue, (SELECT SUM(x.revenue)
        FROM fact_order_line x WHERE x.product_id = o.product_id
        AND x.order_line_id <= o.order_line_id) FROM fact_order_line o""",
}
"""The answers that the runtime does not confirm, asked again in plain SQL.  Both
were read from the formal query; they share no code."""

BY_HAND: dict[int, tuple[Any, ...]] = {
    63: (("C1", "2/3", 3), ("C2", "0", 4), ("C3", "0", 4), ("C5", "1", 1), ("C6", "1", 1)),
    103: (("K2", 1), ("K3", 2), ("K4", 3), ("K5", 1)),
    105: (("K1",), ("K5",)),
    111: (("W1",),),
    115: (("K1", True), ("K2", True), ("K3", True), ("K5", False)),
    126: (("2024-02", "300.00", None), ("2024-03", "91.00", "300.00"),
          ("2024-05", "226.40", "91.00"), ("2024-06", "60.00", "226.40")),
    127: (("North", "391.00", 1), ("South", "286.40", 2)),
}  # fmt: skip
"""Those that take a recursion or a rate, worked out on paper from the rows."""


@pytest.mark.parametrize("number", BY_SQL)
def test_plain_sql_gives_the_same_answer(number: int) -> None:
    _confirm(CASE[f"AB-SEM-{number:03}"], BY_SQL[number])


def _confirm(case: Case, sql: str) -> None:
    columns = case.expected.columns  # type: ignore[union-attr]
    with fixtures.build(case.fixture).con as con:
        rows = con.execute(sql).fetchall()
    cells = [
        [corpus.cell(c.type, v) for c, v in zip(columns, r, strict=True)] for r in rows
    ]
    assert matches(case.expected, Successful(columns=columns, rows=cells))


@pytest.mark.parametrize("number", BY_HAND)
def test_the_answer_worked_out_by_hand(number: int) -> None:
    rows = CASE[f"AB-SEM-{number:03}"].expected.rows  # type: ignore[union-attr]
    assert {tuple(map(_two_thirds, r)) for r in rows} == set(BY_HAND[number])


def _two_thirds(value: Any) -> Any:
    return "2/3" if str(value).startswith("0.6666666666") else value


def test_a_case_that_asks_for_no_rows_still_has_columns() -> None:
    empty = [c.expected for c in CASE.values() if isinstance(c.expected, Empty)]
    assert empty and all(isinstance(e.columns[0], Column) for e in empty)


# --------------------------------------------------------------------------
# The discovery track
# --------------------------------------------------------------------------

_BRANDS = """SELECT brand, sold, refunded FROM
    (SELECT brand, SUM(revenue) AS sold FROM fact_order_line
     JOIN dim_product USING (product_id) GROUP BY 1)
    FULL JOIN (SELECT brand, SUM(refund) AS refunded FROM fact_return_line
     JOIN dim_product USING (product_id) GROUP BY 1) USING (brand)"""
DIS_BY_SQL: dict[int, str] = {
    23: """SELECT region, SUM(revenue) FROM fact_order_line o JOIN dim_customer c
        ON c.customer_id = o.customer_id AND c.valid_from <= o.ordered_at
        AND (c.valid_to IS NULL OR c.valid_to > o.ordered_at) GROUP BY 1""",
    24: _BRANDS,
    28: "SELECT order_number, COUNT(*)::INT FROM fact_order_line GROUP BY 1",
    33: """SELECT i, region, SUM(revenue) FROM fact_order_line o
        CROSS JOIN (VALUES (TIMESTAMP '2024-05-31'), (TIMESTAMP '2024-06-15'),
                           (TIMESTAMP '2024-06-30')) v(i)
        JOIN dim_customer c ON c.customer_id = o.customer_id AND c.valid_from <= i
        AND (c.valid_to IS NULL OR c.valid_to > i) GROUP BY 1, 2""",
    37: _BRANDS,
}  # fmt: skip
"""The discovery answers with rows of the shop that the runtime does not confirm."""


@pytest.mark.parametrize("number", DIS_BY_SQL)
def test_plain_sql_gives_the_same_discovery_answer(number: int) -> None:
    _confirm(CASE[f"AB-DIS-{number:03}"], DIS_BY_SQL[number])


def test_the_second_description_of_the_shop_is_the_declared_model() -> None:
    from tests.dgm_ab.model import build_model

    m = build_model()
    said = {t: dict(held) for t, held in space.SHOP.types.items()}
    assert said == {
        n.name: {p: str(k).partition("(")[0] for p, k in n.properties.items()}
        for n in m.node_types
    }
    assert set(space.SHOP.edges) == {
        (e.source, e.label, e.target) for e in m.edge_types
    }
    assert len(space.SHOP.edges) == len(m.edge_types)
    kinds = {f"{a.fact}.{a.key}": a.kind.name for a in m.sigma
             if type(a).__name__ == "Additivity"}  # fmt: skip
    assert space.SHOP.additivity == kinds


def test_a_walk_goes_both_ways_and_a_loop_needs_an_edge() -> None:
    line = space.Schema(
        {"A": {}, "B": {}, "C": {}}, (("A", "x", "B"), ("C", "y", "B")), {}
    )
    assert space.distance(line, "A") == {"A": 0, "B": 1, "C": 2}
    assert space.scope(line, ("A", "C"), 1) == set()
    assert space.scope(line, ("A", "C"), 2) == {"A", "B", "C"}
    # {A,B} {B,C} {A,C}, and B twice, under its two labels
    assert space.anchor_sets(line, 2, 2) == 4
    assert space.anchor_sets(line._replace(edges=()), 2, 2) == 0


def test_a_question_is_as_far_as_the_moves_that_change_it() -> None:
    a = space.Question("SUM", "ShipmentLine.freight_cost", "Carrier.name")
    b = a._replace(fn="AVG", filters=frozenset({"ShipmentLine.quantity >"}))
    assert (space.distance_of(a, a), space.distance_of(a, b)) == (0, 2)
    assert space.distance_of(b, a) == 2
