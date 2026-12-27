"""The databases that the cases run on, by the name a case gives (AB-06, #206).

``base`` is the hand-written shop of ``edge_data.py``.  ``negative/<name>`` is the
shop with one invalid change of :data:`~tests.dgm_ab.edge_data.INVALID`.
``variant/<name>`` is valid data under a model that declares one thing in another
way: the matrix row needs it, and the reference model does not have it.
"""

from __future__ import annotations

import dataclasses
import hashlib
import json
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from functools import cache
from typing import Any

import duckdb

from sqldim.core.query.dgm.annotations import (
    BridgeSemantics,
    MedallionLayer,
    MedallionLayerKind,
    RolePlaying,
    WeightConstraint,
)
from sqldim.core.query.dgm.model import DGMModel, Reference, RelationTable
from tests.dgm_ab import edge_data, model
from tests.dgm_ab.oracle import Row


def _undated_lines(m: DGMModel) -> DGMModel:
    def undated(n: Any) -> Any:
        if n.name != "OrderLine":
            return n
        return dataclasses.replace(
            n, mapping=dataclasses.replace(n.mapping, event_time=None)
        )

    return dataclasses.replace(m, node_types=tuple(map(undated, m.node_types)))


def _dated_parents(m: DGMModel) -> DGMModel:
    held = RelationTable(
        "bridge_category_parent", ("category_id",), ("parent_id",),
        Reference.ENTITY_KEY, valid_from="valid_from", valid_to="valid_to",
    )  # fmt: skip

    def dated(e: Any) -> Any:
        if e.label != "child_of":
            return e
        return dataclasses.replace(e, mapping=held, validity=True, many_to_many=True)

    return dataclasses.replace(m, edge_types=tuple(map(dated, m.edge_types)))


def _with_currency(m: DGMModel) -> DGMModel:
    """One more dimension.  The spaces are computed from the declaration alone, so it
    has no table."""
    currency = dataclasses.replace(
        next(n for n in m.node_types if n.name == "Campaign"),
        name="Currency", properties={"code": m.node("Campaign").properties["name"]},
    )  # fmt: skip
    layer = MedallionLayer("Currency", MedallionLayerKind.SILVER)
    return dataclasses.replace(
        m, node_types=(*m.node_types, currency), sigma=(*m.sigma, layer)
    )


def _without_edges(m: DGMModel) -> DGMModel:
    """The annotations of an edge type go with it, and so do the roles of Date."""
    of_edges = (BridgeSemantics, WeightConstraint, RolePlaying)
    kept = tuple(a for a in m.sigma if not isinstance(a, of_edges))
    return dataclasses.replace(m, edge_types=(), sigma=kept)


def _without_properties(m: DGMModel) -> DGMModel:
    def bare(n: Any) -> Any:
        if n.name not in ("Product", "Category"):
            return n
        return dataclasses.replace(n, properties={})

    return dataclasses.replace(m, node_types=tuple(map(bare, m.node_types)))


@dataclass(frozen=True)
class Variant:
    text: str
    declare: Callable[[DGMModel], DGMModel]
    data: tuple[str, ...] = ()


VARIANTS: dict[str, Variant] = {
    "no-event-time": Variant(
        "`OrderLine` is declared without its event time", _undated_lines
    ),
    "dated-hierarchy": Variant(
        "`child_of` is held in a table with a validity window",
        _dated_parents,
        (
            "CREATE TABLE bridge_category_parent (category_id VARCHAR, "
            "parent_id VARCHAR, valid_from TIMESTAMP, valid_to TIMESTAMP)",
            "INSERT INTO bridge_category_parent VALUES ('K2', 'K1', NULL, NULL), "
            "('K3', 'K2', NULL, NULL), ('K5', 'K1', NULL, NULL), "
            "('K4', 'K5', NULL, '2024-03-01'), ('K4', 'K3', '2024-03-01', NULL)",
        ),
    ),
    "unconnected": Variant(
        "one more dimension, `Currency`, that no edge type reaches", _with_currency
    ),
    "no-edges": Variant("the same types without any edge type", _without_edges),
    "no-properties": Variant(
        "`Product` and `Category` declare no property", _without_properties
    ),
}


@dataclass(frozen=True)
class Fixture:
    con: duckdb.DuckDBPyConnection
    model: DGMModel


_FILES = tempfile.TemporaryDirectory(prefix="dgm-ab-")


@cache
def _stored(name: str) -> tuple[str, DGMModel]:
    """The fixture written to a file, once, and the model it is declared with."""
    kind, _, which = name.partition("/")
    declared = model.build_model()
    con = edge_data.broken(which) if kind == "negative" else edge_data.shop()
    if kind == "variant":
        for statement in VARIANTS[which].data:
            con.execute(statement)
        declared = VARIANTS[which].declare(declared)
    file = f"{_FILES.name}/{name.replace('/', '-')}.duckdb"
    con.execute(f"ATTACH '{file}' AS stored")
    con.execute("COPY FROM DATABASE memory TO stored")
    con.close()
    return file, declared


@cache
def _opened(name: str) -> tuple[duckdb.DuckDBPyConnection, DGMModel]:
    file, declared = _stored(name)
    return duckdb.connect(file, read_only=True), declared


def build(name: str) -> Fixture:
    """A connection that cannot write, so no case can change what another reads."""
    con, declared = _opened(name)
    return Fixture(con.cursor(), declared)


def rows(con: duckdb.DuckDBPyConnection) -> dict[str, list[Row]]:
    """Every row of every table, for the oracle."""
    out: dict[str, list[Row]] = {}
    for (table,) in sorted(con.execute("SHOW TABLES").fetchall()):
        found = con.execute(f"SELECT * FROM {table}")
        names = [d[0] for d in found.description or ()]
        out[table] = [dict(zip(names, r)) for r in found.fetchall()]
    return out


DATASET_VERSION = "shop-1"


def dataset_sha256() -> str:
    """The hash of the rows of the base shop, whatever order they are stored in."""
    with edge_data.shop() as con:
        content = {
            t: sorted(json.dumps(r, default=str, sort_keys=True) for r in found)
            for t, found in rows(con).items()
        }
    return hashlib.sha256(json.dumps(content, sort_keys=True).encode()).hexdigest()
