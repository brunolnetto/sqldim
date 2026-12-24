"""The reference model is well formed, minimal and accepted by the runtime (#202)."""

from __future__ import annotations

from collections import Counter
from collections.abc import Iterator

import duckdb
import pytest

from sqldim.core.query.dgm import (
    EVENTUALLY,
    SHORTEST,
    UNBOUNDED,
    BridgeHop,
    DGMPlanner,
    DGMQuery,
    PathPred,
    PropRef,
    QueryTarget,
    Repeat,
    ScalarPred,
    VerbHop,
    VerbHopInverse,
)
from sqldim.core.query.dgm.annotations import (
    TIME,
    Additivity,
    AdditivityKind,
    BridgeSemantics,
    Conformed,
    Grain,
    WeightConstraint,
)
from sqldim.core.query.dgm.model import (
    ANNOTATION_KINDS,
    EdgeKind,
    ForeignKey,
    Holder,
    NodeKind,
    Reference,
    RelationTable,
)
from sqldim.core.query.dgm.nl.supervisor._tools_invariants import evaluate_invariant
from sqldim.core.query.dgm.planner import InvalidQuery
from tests.dgm_ab import model, model_page
from tests.dgm_ab.capabilities import CAPABILITIES, Status

MODEL = model.build_model()
NAMES = {n.name for n in MODEL.node_types}
LABELS = [e.label for e in MODEL.edge_types]
FACTS = [n for n in MODEL.node_types if n.kind is NodeKind.FACT]
COLUMNS = {t: {c.name: c for c in cols} for t, cols in model.TABLES.items()}


def test_committed_page_is_current() -> None:
    assert model_page.committed() == model_page.render(), (
        "regenerate: PYTHONPATH=. python -m tests.dgm_ab.model_page --write"
    )


# --------------------------------------------------------------------------
# The declaration against §2
# --------------------------------------------------------------------------


def test_sigma_is_complete_and_the_partition_holds() -> None:
    assert MODEL.sigma_kinds == ANNOTATION_KINDS
    assert [p for e in MODEL.edge_types for p in MODEL.partition_problems(e)] == []
    assert len(LABELS) == len(set(LABELS))  # a label names one edge type


def test_every_fact_states_its_grain_and_its_time() -> None:
    declared = {g.fact for g in MODEL.annotations(Grain)}
    assert declared == {n.name for n in FACTS} == set(model.GRAIN)
    assert set(model.ENTITY) == NAMES - declared
    for n in FACTS:
        assert n.mapping is not None and n.mapping.event_time, n.name


def test_every_number_of_a_fact_has_an_additivity() -> None:
    kinds = {(a.fact, a.key): a for a in MODEL.annotations(Additivity)}
    numbers = {
        (n.name, k)
        for n in FACTS
        for k, t in n.properties.items()
        if t.name in ("Integer", "Real")
    }
    assert set(kinds) == numbers
    stock = kinds["InventorySnapshot", "on_hand"]
    assert stock.kind is AdditivityKind.SEMI_ADDITIVE and stock.over == {TIME}
    price = kinds["OrderLine", "unit_price"]
    assert price.kind is AdditivityKind.NON_ADDITIVE


def test_every_bridge_states_its_meaning() -> None:
    bridges = {e.label for e in MODEL.edge_types if e.kind is EdgeKind.BRIDGE}
    assert {a.bridge for a in MODEL.annotations(BridgeSemantics)} == bridges
    weighted = {e.label for e in MODEL.edge_types if e.weighted}
    assert {a.bridge for a in MODEL.annotations(WeightConstraint)} == weighted


def test_a_conformed_dimension_reaches_each_of_its_facts() -> None:
    reached: dict[str, set[str]] = {}
    for e in MODEL.edge_types:
        if e.kind is EdgeKind.VERB:
            reached.setdefault(e.source, set()).add(e.target)
    conformed = {a.dim: set(a.fact_types) for a in MODEL.annotations(Conformed)}
    several = {d: facts for d, facts in reached.items() if len(facts) > 1}
    assert several.pop("Carrier") == {"ShipmentLine", "DeliveryEvent"}
    assert conformed == several  # Carrier is shared and not conformed, on purpose


# --------------------------------------------------------------------------
# The mapping against the logical schema
# --------------------------------------------------------------------------


def _references() -> Iterator[tuple[str, str, str]]:
    """``(relation, column, relation.column)`` for every column an edge reads."""
    for e in MODEL.edge_types:
        ends = [MODEL.node(e.source), MODEL.node(e.target)]
        tables = [n.mapping for n in ends if n is not None and n.mapping is not None]
        source, target = tables
        m = e.mapping
        if isinstance(m, ForeignKey):
            held = m.holder is Holder.SOURCE
            holder, other = (source, target) if held else (target, source)
            key = (other.version_key if m.references is Reference.VERSION_KEY
                   else other.entity_key[0])  # fmt: skip
            yield holder.relation, m.columns[0], f"{other.relation}.{key}"
        else:
            assert isinstance(m, RelationTable)
            yield m.relation, m.source[0], f"{source.relation}.{source.entity_key[0]}"
            yield m.relation, m.target[0], f"{target.relation}.{target.entity_key[0]}"


def test_every_reference_is_an_edge_type_and_back() -> None:
    stated = {
        (t, c.name, c.role.partition("→ ")[2])
        for t, cols in model.TABLES.items()
        for c in cols
        if "→" in c.role
    }
    assert set(_references()) == stated


def test_every_column_is_mapped() -> None:
    mapped: dict[str, set[str]] = {t: set() for t in model.TABLES}
    for n in MODEL.node_types:
        assert n.mapping is not None
        mapped[n.mapping.relation] |= set(n.mapping.columns())
        keys = [c.name for c in model.TABLES[n.mapping.relation] if "key" in c.role]
        versions = [n.mapping.version_key] if n.mapping.version_key else []
        assert keys == [*versions, *n.mapping.entity_key], n.name
    for relation, column, _ in _references():
        mapped[relation].add(column)
    for e in MODEL.edge_types:
        if isinstance(m := e.mapping, RelationTable):
            extra = (*m.props.values(), m.valid_from, m.valid_to)
            mapped[m.relation] |= {c for c in extra if c}
    stated = {
        t: {n for n, c in cols.items() if not c.role.startswith("derived")}
        for t, cols in COLUMNS.items()
    }
    assert mapped == stated


# --------------------------------------------------------------------------
# Against the capability matrix
# --------------------------------------------------------------------------

EVALUATED = {
    c.id: c
    for c in CAPABILITIES
    if c.track in ("SEM", "DIS") and c.status is not Status.OUT_OF_SCOPE
}


def test_every_evaluated_row_is_exercised() -> None:
    assert set(model.EXERCISES) == set(EVALUATED)


def test_nothing_is_in_the_model_without_a_use() -> None:
    used = Counter(n for names in model.EXERCISES.values() for n in names.split())
    assert set(used) == NAMES | set(LABELS)
    assert set(model.WHY) == set(LABELS)


@pytest.mark.parametrize("row", model.EXERCISES)
def test_the_types_of_a_row_are_connected(row: str) -> None:
    """An edge type is listed with both of its ends."""
    names = set(model.EXERCISES[row].split())
    for e in MODEL.edge_types:
        if e.label in names:
            assert {e.source, e.target} <= names, e.label


def test_variants_name_situations_of_the_matrix() -> None:
    needs = {(c.id, n.slug) for c in EVALUATED.values() for n in c.needs}
    assert set(model.VARIANTS) <= needs


# --------------------------------------------------------------------------
# Against the runtime
# --------------------------------------------------------------------------

#: Enough rows to give every declared type a value and each question below an
#: answer that can be worked out by hand.  The dataset itself is #204.
ROWS = {
    "dim_customer": "(1, 'C1', 'Ana', 'N', 'home', 1990, '2024-01-01', '2024-06-01', "
    "FALSE), (2, 'C1', 'Ana', 'S', 'home', 1990, '2024-06-01', NULL, TRUE)",
    "dim_category": "('K1', 'All', NULL), ('K2', 'Shoes', 'K1'), ('K3', 'Boots', 'K2')",
    "dim_product": "('P1', 'Boot', 'Acme', 'K3')",
    "dim_supplier": "('F1', 'One'), ('F2', 'Two')",
    "bridge_product_supplier": "('P1', 'F1', '2024-01-01', '2024-06-01'), "
    "('P1', 'F2', '2024-06-01', NULL)",
    "dim_date": "('2024-05-01', '2024-05', '2024-Q2', 2024), "
    "('2024-07-01', '2024-07', '2024-Q3', 2024)",
    "dim_carrier": "('T1', 'Fast')",
    "dim_campaign": "('G1', 'Winter', 'mail'), ('G2', 'Shoes', 'web')",
    "dim_warehouse": "('W1', 'Main', 'BR', 'W2'), ('W2', 'Port', 'BR', 'W1')",
    "bridge_warehouse_route": "('W1', 'W2', 4.5)",
    "fact_order_line": "('L1', 'O1', 'C1', 'P1', '2024-05-01', '2024-07-01', "
    "'2024-05-01 10:00', 2, 10.10, 20.20), "
    "('L2', 'O2', 'C1', 'P1', '2024-07-01', NULL, '2024-07-01 10:00', 1, 10.10, 10.10)",
    "bridge_order_campaign": "('L1', 'G1', 0.25), ('L1', 'G2', 0.75)",
    "fact_shipment_line": "('S1', 'L1', 'W1', 'T1', '2024-05-01', '2024-05-01 12:00', "
    "'2024-05-03', NULL, 1, 3.50), ('S2', 'L1', 'W2', 'T1', '2024-05-01', "
    "'2024-05-01 13:00', '2024-05-03', '2024-05-02', 1, 3.50)",
    "fact_delivery_event": "('E1', 'S1', 'E2', 'T1', 'PICKED_UP', TRUE, "
    "'2024-05-01 12:00', '2024-05-02'), ('E2', 'S1', NULL, 'T1', 'EXCEPTION', FALSE, "
    "'2024-05-02', '2024-05-09'), ('E3', 'S2', NULL, 'T1', 'DELIVERED', TRUE, "
    "'2024-05-02', '2024-05-02')",
    "bridge_event_cause": "('E1', 'E2')",
    "fact_return_line": "('R1', 'L1', 1, 'P1', '2024-07-01', '2024-07-01 09:00', 1, "
    "10.10, NULL)",
    "fact_inventory_snapshot": "('2024-05-01', 'W1', 'P1', 5, 40), "
    "('2024-05-01', 'W2', 'P1', 7, 40)",
}


@pytest.fixture(scope="module")
def con() -> Iterator[duckdb.DuckDBPyConnection]:
    assert set(ROWS) == set(model.TABLES)
    with duckdb.connect() as c:
        for statement in model.ddl():
            c.execute(statement)
        for table, rows in ROWS.items():
            c.execute(f"INSERT INTO {table} VALUES {rows}")
        yield c


@pytest.mark.parametrize("name", ["H3", "M1", "M2", "M4", "M6", "M7"])
def test_the_invariants_hold(con: duckdb.DuckDBPyConnection, name: str) -> None:
    result = evaluate_invariant(name, MODEL, con, 5)
    assert result.violations == [] and result.checked > 0


def _plan(q: DGMQuery) -> str:
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB, model=MODEL)  # type: ignore[arg-type]
    return planner.plan_query(q).query_text


def lines() -> DGMQuery:
    return DGMQuery().anchor("fact_order_line", "o")


PARENT = BridgeHop(
    "k", "child_of", "a", table="dim_category", on="a.category_id = k.parent_id"
)
PARCEL = BridgeHop(
    "o", "fulfilled_by", "s", table="fact_shipment_line",
    on="s.order_line_id = o.order_line_id",
)  # fmt: skip


def by_region(mode: str) -> DGMQuery:
    how = {"event_time": "ordered_at"} if mode == "AS_WAS" else {}
    q = lines().join_dim("dim_customer", "customer_id", "customer_id", mode=mode, **how)
    return q.group_by("d_dim_customer.region").agg(v="SUM(o.revenue)")


def rolled_up() -> DGMQuery:
    product = VerbHopInverse(
        "o", "ordered_in", "p", table="dim_product", on="p.product_id = o.product_id"
    )
    filed = BridgeHop(
        "p", "classified_in", "k", table="dim_category",
        on="k.category_id = p.category_id",
    )  # fmt: skip
    q = lines().path_join(product).path_join(filed)
    q = q.path_join(Repeat(PARENT, 0, UNBOUNDED))
    return q.group_by("a.category_id").agg(v="SUM(o.revenue)")


def split_lines() -> DGMQuery:
    first = ScalarPred(PropRef("o", "order_number"), "=", "O1")
    q = lines().path_join(PARCEL).where(first).group_by("o.order_line_id")
    return q.agg(v="SUM(o.revenue)", n="COUNT(s.shipment_line_id)")


def backups() -> DGMQuery:
    hop = BridgeHop(
        "w", "backed_up_by", "b", table="dim_warehouse",
        on="b.warehouse_id = w.backup_id",
    )  # fmt: skip
    q = DGMQuery().anchor("dim_warehouse", "w").path_join(Repeat(hop, 1, UNBOUNDED))
    return q.group_by("w.warehouse_id").agg(n="COUNT(b.warehouse_id)", over="PATHS")


def suppliers_at(instant: str) -> DGMQuery:
    hop = BridgeHop(
        "p", "supplied_by", "c", table="bridge_product_supplier",
        on="c.product_id = p.product_id",
    )  # fmt: skip
    q = DGMQuery().anchor("dim_product", "p").path_join(hop).as_of(instant)
    return q.group_by("c.supplier_id").agg(n="COUNT(*)", over="PATHS")


def first_parcel_from(warehouse: str) -> DGMQuery:
    here = ScalarPred(PropRef("s", "warehouse_id"), "=", warehouse)
    return _ids(lines().where(PathPred("o", PARCEL, here, strategy=SHORTEST())), "o")


def reaches_an_exception() -> DGMQuery:
    after = BridgeHop(
        "e", "followed_by", "n", table="fact_delivery_event",
        on="n.event_id = e.next_event_id",
    )  # fmt: skip
    late = ScalarPred(PropRef("n", "status"), "=", "EXCEPTION")
    path = PathPred("e", Repeat(after, 0, UNBOUNDED), late, temporal_mode=EVENTUALLY)
    return _ids(DGMQuery().anchor("fact_delivery_event", "e").where(path), "e")


def _ids(q: DGMQuery, alias: str) -> DGMQuery:
    key = {"o": "order_line_id", "e": "event_id"}[alias]
    return q.group_by(f"{alias}.{key}").agg(n=f"COUNT({alias}.{key})")


@pytest.mark.parametrize(
    ("q", "rows"),
    [
        (by_region("AS_WAS"), [("N", 20.20), ("S", 10.10)]),
        (by_region("AS_IS"), [("S", 30.30)]),
        (rolled_up(), [("K1", 30.30), ("K2", 30.30), ("K3", 30.30)]),
        (split_lines(), [("L1", 20.20, 2)]),  # two parcels, counted once
        (backups(), [("W1", 1), ("W2", 1)]),  # W1 ⇄ W2 ends before a revisit
        (suppliers_at("2024-06-01"), [("F2", 1)]),  # valid_to is exclusive
        (first_parcel_from("W1"), [("L1", 1)]),  # S1 precedes S2 on a tie
        (first_parcel_from("W2"), []),
        (reaches_an_exception(), [("E1", 1), ("E2", 1)]),
    ],
    ids=["as-was", "as-is", "roll-up", "fan-out", "cycle", "dated-edge",
         "shortest-tie", "shortest-only", "trace"],
)  # fmt: skip
def test_questions_over_the_model(
    con: duckdb.DuckDBPyConnection, q: DGMQuery, rows: list[tuple]
) -> None:
    got = con.execute(_plan(q)).fetchall()
    exact = [tuple(round(float(v), 2) if hasattr(v, "quantize") else v for v in r)
             for r in got]  # fmt: skip
    assert sorted(exact) == rows


@pytest.mark.parametrize(
    ("fact", "measure"),
    [
        ("fact_order_line", "unit_price"),
        ("fact_inventory_snapshot", "on_hand"),
        ("fact_inventory_snapshot", "network_on_order"),
    ],
)
def test_a_forbidden_sum_is_rejected(fact: str, measure: str) -> None:
    with pytest.raises(InvalidQuery, match=measure):
        _plan(DGMQuery().anchor(fact, "f").agg(total=f"SUM(f.{measure})"))


@pytest.mark.parametrize(("measure", "allowed"), [("on_hand", True),
                                                  ("network_on_order", False)])  # fmt: skip
def test_a_level_summed_within_one_day(measure: str, allowed: bool) -> None:
    """Stock adds up across warehouses; a network-wide figure does not."""
    q = DGMQuery().anchor("fact_inventory_snapshot", "f").group_by("f.snapshot_date")
    q = q.agg(total=f"SUM(f.{measure})")
    if allowed:
        assert "SUM" in _plan(q).upper()
    else:
        with pytest.raises(InvalidQuery, match=measure):
            _plan(q)


def test_an_undeclared_edge_is_rejected() -> None:
    hop = VerbHop("c", "liked", "o", table="fact_order_line",
                  on="o.customer_id = c.customer_id")  # fmt: skip
    with pytest.raises(InvalidQuery, match="liked"):
        _plan(DGMQuery().anchor("dim_customer", "c").path_join(hop))
