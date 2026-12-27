"""How each SEM case is put to ``sqldim`` (AB-07, #207).

The runtime has no parser for the notation of §5.1, so each formal query is written
here a second time, with the constructs of the runtime.  The rules of the adapter:

* it uses the construct that states the query, and never computes part of the
  answer itself.  Where there is none, it says so with :func:`absent`;
* a SQL fragment is used only where the runtime takes no other form;
* it does not read the expected answer, and a case that comes out wrong is not
  written in another way until it comes out right.

:func:`observe` runs one case and says how it ended.  Errors become outcomes by
their type, and a rejection names its rule through :data:`RULE_OF`, which reads
the message and not the case.
"""

from __future__ import annotations

import asyncio
import re
from collections.abc import Callable, Sequence
from datetime import datetime, timedelta, timezone
from typing import Any

import duckdb

from sqldim.core.query import dgm
from sqldim.core.query.dgm import (
    ALL,
    AND,
    EVENTUALLY,
    GLOBALLY,
    K_SHORTEST,
    MIN_WEIGHT,
    NEXT,
    NOT,
    ONCE,
    OR,
    PREVIOUSLY,
    SHORTEST,
    UNBOUNDED,
    AggRef,
    ArithExpr,
    BridgeHop,
    Compose,
    DGMPlanner,
    DGMQuery,
    PathPred,
    PropRef,
    Quantifier,
    QueryTarget,
    Repeat,
    RepeatMode,
    ScalarPred,
    SinceMode,
    UntilMode,
    VerbHop,
    VerbHopInverse,
    WinRef,
)
from sqldim.core.query.dgm._where import typed_refusal
from sqldim.core.query.dgm.algebra import ComposeOp, QuestionAlgebra
from sqldim.core.query.dgm.nl.supervisor._auth import Action
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._tools import build_registry
from sqldim.core.query.dgm.nl.supervisor._validation import bind_plan
from sqldim.core.query.dgm.planner import UnsupportedConstruct
from sqldim.exceptions import SemanticError
from tests.dgm_ab import fixtures
from tests.dgm_ab.corpus import cell
from tests.dgm_ab.fixtures import Fixture
from tests.dgm_ab.schema import Case, Column, Empty, Error, Rejected, Successful
from tests.dgm_ab.schema import Unsupported as UnsupportedOutcome
from tests.supervisor._fakes import auth, plan, step, tool_context

# --------------------------------------------------------------------------
# Errors to outcomes
# --------------------------------------------------------------------------

RULE_OF: tuple[tuple[str, str], ...] = (
    (r"^AD2:", "AD2"),
    (r"^AD3:", "AD3"),
    (r"^DA1:", "DA1"),
    (r"^DA2:", "DA2"),
    # §3.2 and DA2 ask for the same declaration, Conformed(d, facts)
    (r"^§3\.2: .* is not declared Conformed", "DA2"),
    (r"^DA3:", "DA3"),
    (r"\(R2\)", "R2"),
    (r"\(R3\)", "R3"),
    (r"\(R4\)", "R4"),
    (r"\(TO2\)", "TO2"),
    (r"^§2\.1: ", "a hop follows a declared edge type"),
    (r"^§2\.4: .* a property of the dimension", "a dimension attribute is not summed"),
    (r"AS_WAS, the default \(§2\.5\)", "AS_WAS needs an event time"),
    (r"node_resolution=STRICT rejects", "STRICT rejects a missing version"),
    (r"state node_resolution=", "a missing version needs a stated policy"),
    (r"C ∩ L ≠ ∅ is rejected", "a path alias is not an alias of the context"),
    (r"K_SHORTEST needs a whole k ≥ 1", "K_SHORTEST k ≥ 1"),
    (r"^§5\.2\.3: .* needs an ORDER BY", "a rank function needs an order"),
    (r"NULL is not a literal", "NULL is not a literal"),
    (r"is not a time-ordered edge type", "a past mode needs a time-ordered path"),
    (
        r"FORALL with ONCE or SINCE is rejected",
        "FORALL is not combined with ONCE or SINCE",
    ),
    (r"^B1 Where only admits PropRef", "Where reads PropRef only"),
    (r"^B2 Having only admits AggRef", "Having reads AggRef only"),
    (r"^PathPred is not allowed in Having", "Having takes no PathPred"),
    (r"^B3 Qualify only admits WinRef", "Qualify reads WinRef only"),
    (r"read after an aggregation that consumed", "Band 3 reads no consumed alias"),
    (r"^PathPred is not allowed in Qualify", "Qualify takes no PathPred"),
)
"""The rule that a message of the runtime names.  The first that matches counts;
a rejection that matches none names no rule, and is not credited."""


def rule_of(message: str) -> str | None:
    return next((rule for text, rule in RULE_OF if re.search(text, message)), None)


class Absent(Exception):
    """The runtime has no construct that states the query."""


def absent(construct: str) -> Any:
    raise Absent(construct)


def _refusal(exc: Exception) -> Any:
    """The outcome of an error.  A typed refusal of the SQL is one of the runtime."""
    known = typed_refusal(exc) or exc
    message, name = str(known), type(known).__name__
    if isinstance(known, Absent):
        return UnsupportedOutcome(feature=message, error_type="no construct")
    if isinstance(known, (UnsupportedConstruct, NotImplementedError)):
        return UnsupportedOutcome(feature=message or name, error_type=name)
    if isinstance(known, SemanticError):
        return Rejected(rule=rule_of(message), message=message)
    stage = "execution" if isinstance(known, duckdb.Error) else "construction"
    return Error(stage=stage, error_type=name, message=message)


# --------------------------------------------------------------------------
# Results to answers
# --------------------------------------------------------------------------

_TYPES = (
    (r"(TINY|SMALL|BIG|HUGE|U\w+)?INT(EGER)?$", "integer"),
    (r"DECIMAL", "decimal"),
    (r"(DOUBLE|FLOAT)$", "real"),
    (r"BOOLEAN$", "boolean"),
    (r"DATE$", "date"),
    (r"TIMESTAMP", "timestamp"),
    (r"(VARCHAR|ENUM)", "text"),
)


def _kind(sql_type: object) -> str:
    for pattern, kind in _TYPES:
        if re.match(pattern, str(sql_type)):
            return kind
    raise TypeError(f"no column type for {sql_type}")


def _repeats(names: Sequence[str], rows: Sequence[Sequence[Any]], i: int) -> bool:
    """Whether column *i* is an earlier one again, as a join on a key returns it.
    DuckDB adds a number to the second name."""
    first = re.sub(r"_\d+$", "", names[i])
    if first not in names[:i]:
        return False
    return all(r[i] == r[names.index(first)] for r in rows)


def answer(
    names: Sequence[str], kinds: Sequence[str], rows: Sequence[Sequence[Any]]
) -> Any:
    """A result as an outcome.  A key that a join returns twice is one column."""
    keep = [i for i in range(len(names)) if not _repeats(names, rows, i)]
    columns = tuple(Column(name=names[i], type=kinds[i]) for i in keep)  # type: ignore[arg-type]
    if not rows:
        return Empty(columns=columns)
    cells = tuple(tuple(cell(kinds[i], r[i]) for i in keep) for r in rows)
    return Successful(columns=columns, rows=cells)


def _run_sql(fixture: Fixture, sql: str) -> Any:
    found = fixture.con.execute(sql)
    head = found.description or []
    return answer([d[0] for d in head], [_kind(d[1]) for d in head], found.fetchall())


# --------------------------------------------------------------------------
# Building blocks
# --------------------------------------------------------------------------

Build = Callable[[Fixture, str], Any]
BUILDERS: dict[str, Build] = {}
"""How each need is asked: by capability (without ``SEM-``) and need."""


def asks(*needs: str) -> Callable[[Build], Build]:
    def add(build: Build) -> Build:
        BUILDERS.update(dict.fromkeys(needs, build))
        return build

    return add


def is_(ref: str, op: str, value: object) -> ScalarPred:
    return ScalarPred(PropRef(ref), op, value)


def _hop(cls: type, near: str, label: str, far: str, table: str, on: str) -> Any:
    return cls(near, label, far, table=table, on=on)


PLACED = _hop(VerbHop, "c", "placed", "o", "fact_order_line",
              "o.customer_id = c.customer_id")  # fmt: skip
RETURNED = _hop(VerbHop, "c", "returned", "r", "fact_return_line",
                "r.customer_version_id = c.customer_version_id")  # fmt: skip
ORDERED_IN = _hop(VerbHop, "p", "ordered_in", "o", "fact_order_line",
                  "o.product_id = p.product_id")  # fmt: skip
RETURNED_IN = _hop(VerbHop, "p", "returned_in", "r", "fact_return_line",
                   "r.product_id = p.product_id")  # fmt: skip
HELD_IN = _hop(VerbHop, "p", "held_in", "i", "fact_inventory_snapshot",
               "i.product_id = p.product_id")  # fmt: skip
FULFILLED = _hop(BridgeHop, "o", "fulfilled_by", "s", "fact_shipment_line",
                 "s.order_line_id = o.order_line_id")  # fmt: skip
TRACKED = _hop(BridgeHop, "s", "tracked_by", "e", "fact_delivery_event",
               "e.shipment_line_id = s.shipment_line_id")  # fmt: skip
FOLLOWED = _hop(BridgeHop, "e", "followed_by", "n", "fact_delivery_event",
                "n.event_id = e.next_event_id")  # fmt: skip
SUPPLIED = _hop(BridgeHop, "p", "supplied_by", "f", "bridge_product_supplier",
                "f.product_id = p.product_id")  # fmt: skip
CHILD_OF = _hop(BridgeHop, "k", "child_of", "a", "dim_category",
                "a.category_id = k.parent_id")  # fmt: skip
BACKED_UP = _hop(BridgeHop, "w", "backed_up_by", "x", "dim_warehouse",
                 "x.warehouse_id = w.backup_id")  # fmt: skip

SOME, EVERY = Quantifier.EXISTS, Quantifier.FORALL


def of(table: str, alias: str, *paths: Any) -> DGMQuery:
    q = DGMQuery().anchor(table, alias)
    for path in paths:
        q.path_join(path)
    return q


def product_lines() -> DGMQuery:
    return of("dim_product", "p", ORDERED_IN)


def line_parcels() -> DGMQuery:
    return of("fact_order_line", "o", FULFILLED)


def stock() -> DGMQuery:
    return of("dim_product", "p", HELD_IN)


def customer_of_line(q: DGMQuery | None = None, **how: Any) -> DGMQuery:
    """The version of the customer that a line reads, by its durable key."""
    how = how or {"event_time": "ordered_at"}
    q = q or of("fact_order_line", "o")
    return q.join_dim("dim_customer", "customer_id", "customer_id", **how)


REGION = "d_dim_customer.region"

# --------------------------------------------------------------------------
# Invariants and typing
# --------------------------------------------------------------------------


class _Source:
    """The fixture as a dataset that declares its model."""

    def __init__(self, fixture: Fixture) -> None:
        self._fixture = fixture

    def __call__(self, dataset_id: str) -> _Source:
        return self

    def dgm_model(self) -> Any:
        return self._fixture.model

    def setup(self) -> None: ...

    def teardown(self) -> None: ...

    def get_connection(self) -> duckdb.DuckDBPyConnection:
        return self._fixture.con

    def get_table_names(self) -> list[str]:
        return []


#: How a witness of each invariant names what is wrong, as the cases ask for it.
_WITNESS: dict[str, Callable[[Any], dict[str, Any]]] = {
    "M2": lambda v: {"customer_id": v["entity_key"][0]},
    "M6": lambda v: {"customer_version_id": v["version_key"]},
    "H3": lambda v: {"instance": v["instance"][0], "property": next(iter(v["values"]))},
}


def _invariant(fixture: Fixture, case: Case) -> Any:
    """``dgm_validate_invariant`` through the dispatcher of the supervisor.  The
    answer has one row for each instance that the witnesses name, or the number of
    instances checked if there is none."""
    arguments: dict[str, Any] = dict(case.input.arguments)  # type: ignore[union-attr]
    bound, errors = bind_plan(plan(step("v", "dgm_validate_invariant", arguments)))
    if errors:
        raise ValueError(errors)
    ctx = tool_context(
        auth({arguments["dataset"]: {Action.READ}}),
        opener=_Source(fixture),  # type: ignore[arg-type]
        deadline=datetime.now(timezone.utc) + timedelta(minutes=1),
    )
    result = asyncio.run(execute_tool(bound.steps[0], build_registry(), ctx))
    if result.data is None:
        raise RuntimeError(str(result.error))
    data = result.data
    named = _WITNESS[arguments["invariant"]]
    seen = [{"holds": data["holds"]} | named(v) for v in data["violations"]]
    seen = seen or [{k: data[k] for k in ("holds", "checked")}]
    kinds = [_PYTHON[type(v)] for v in seen[0].values()]
    return answer(
        list(seen[0]), kinds, list(dict.fromkeys(tuple(r.values()) for r in seen))
    )


_PYTHON = {bool: "boolean", int: "integer", str: "text"}


@asks("INVARIANTS/causal-cycle")
def _(f: Fixture, at: str) -> Any:
    return absent("a check that a CAUSAL edge type is acyclic")


@asks("SCHEMA/undeclared-edge")
def _(f: Fixture, at: str) -> Any:
    shipped = _hop(VerbHop, "p", "shipped_in", "s", "fact_shipment_line",
                   "s.product_id = p.product_id")  # fmt: skip
    q = of("dim_product", "p", shipped).group_by("p.product_id")
    return q.agg(parcels="COUNT(s.shipment_line_id)")


@asks("SCHEMA/ill-typed")
def _(f: Fixture, at: str) -> Any:
    q = of("fact_order_line", "o").where(is_("o.revenue", ">", "many"))
    return q.group_by("o.order_line_id")


# --------------------------------------------------------------------------
# Aggregates, fan-out, additivity
# --------------------------------------------------------------------------


@asks("AGGREGATE/sum-by-attribute")
def _(f: Fixture, at: str) -> Any:
    return product_lines().group_by("p.brand").agg(revenue="SUM(o.revenue)")


@asks("AGGREGATE/min-max-avg")
def _(f: Fixture, at: str) -> Any:
    q = product_lines().group_by("p.brand")
    return q.agg(
        low="MIN(o.unit_price)", high="MAX(o.unit_price)", mean="AVG(o.unit_price)"
    )


@asks("AGGREGATE/no-group")
def _(f: Fixture, at: str) -> Any:
    return of("fact_order_line", "o").agg(revenue="SUM(o.revenue)")


@asks("AGGREGATE/period-in-group")
def _(f: Fixture, at: str) -> Any:
    q = stock().group_by("p.product_id", "i.snapshot_date")
    return q.agg(units="SUM(i.on_hand)")


@asks("AGGREGATE/period-pinned")
def _(f: Fixture, at: str) -> Any:
    q = stock().where(is_("i.snapshot_date", "=", "2024-04-30"))
    return q.group_by("p.product_id").agg(units="SUM(i.on_hand)")


@asks("AGGREGATE/having")
def _(f: Fixture, at: str) -> Any:
    q = product_lines().group_by("p.product_id").agg(revenue="SUM(o.revenue)")
    return q.having(ScalarPred(AggRef("revenue"), ">", 100))


@asks("AGGREGATE/nothing-qualifies")
def _(f: Fixture, at: str) -> Any:
    q = product_lines().where(is_("o.revenue", ">", 1000))
    return q.group_by("p.product_id").agg(revenue="SUM(o.revenue)")


@asks("FANOUT/sum-entities")
def _(f: Fixture, at: str) -> Any:
    return line_parcels().agg(revenue="SUM(o.revenue)")


@asks("FANOUT/count-entities")
def _(f: Fixture, at: str) -> Any:
    return line_parcels().agg(lines="COUNT(o)")


@asks("FANOUT/sum-paths")
def _(f: Fixture, at: str) -> Any:
    return line_parcels().agg(over="PATHS", revenue="SUM(o.revenue)")


@asks("FANOUT/count-paths")
def _(f: Fixture, at: str) -> Any:
    return line_parcels().agg(over="PATHS", paths="COUNT(o)")


@asks("FANOUT/fanout-by-version")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_line(line_parcels()).group_by(REGION)
    return q.agg(revenue="SUM(o.revenue)", parcels="COUNT(s.shipment_line_id)")


@asks("ADDITIVITY/sum-non-additive")
def _(f: Fixture, at: str) -> Any:
    return product_lines().group_by("p.brand").agg(price="SUM(o.unit_price)")


@asks("ADDITIVITY/sum-across-time")
def _(f: Fixture, at: str) -> Any:
    return stock().group_by("p.product_id").agg(units="SUM(i.on_hand)")


@asks("ADDITIVITY/sum-across-entity")
def _(f: Fixture, at: str) -> Any:
    q = stock().group_by("p.product_id", "i.snapshot_date")
    return q.agg(units="SUM(i.network_on_order)")


@asks("ADDITIVITY/sum-dimension-attribute")
def _(f: Fixture, at: str) -> Any:
    q = of("dim_customer", "c").as_of(at).group_by("c.region")
    return q.agg(years="SUM(c.birth_year)")


@asks("CLOSING-VALUE/latest", "CLOSING-VALUE/earliest")
def _(f: Fixture, at: str) -> Any:
    return getattr(dgm, "LATEST", None) or absent("TemporalWindow LATEST, EARLIEST")


@asks("ALLOCATION/weighted-sum")
def _(f: Fixture, at: str) -> Any:
    return absent("PathAgg over a path: it renders the aggregate without the path")


# --------------------------------------------------------------------------
# Versions and validity
# --------------------------------------------------------------------------


@asks("SCD/as-was-entity-key", "SCD/as-was-fixed")
def _(f: Fixture, at: str) -> Any:
    return customer_of_line().as_of(at).group_by(REGION).agg(revenue="SUM(o.revenue)")


def customer_of_return(**how: Any) -> DGMQuery:
    return of("fact_return_line", "r").join_dim(
        "dim_customer", "customer_version_id", "customer_id",
        version_key="customer_version_id", **how,
    )  # fmt: skip


@asks("SCD/as-was-version-key")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_return().as_of(at).group_by(REGION)
    return q.agg(refunded="SUM(r.refund)")


@asks("SCD/as-is-entity-key")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_line(mode="AS_IS").as_of(at)
    q.where(is_("o.ordered_at", "<", "2024-04-01"))
    return q.group_by(REGION).agg(revenue="SUM(o.revenue)")


@asks("SCD/as-is-version-key")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_return(mode="AS_IS").as_of(at)
    q.where(is_("r.returned_at", "<", "2024-04-01"))
    return q.group_by(REGION).agg(refunded="SUM(r.refund)")


@asks("SCD/no-event-time")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_line(mode="AS_WAS")
    return q.group_by(REGION).agg(revenue="SUM(o.revenue)")


@asks("VALIDITY/inside")
def _(f: Fixture, at: str) -> Any:
    return of("dim_customer", "c").as_of(at).group_by("c.customer_id", "c.region")


@asks("VALIDITY/start-inclusive")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_line(mode="AS_IS").as_of(at).where(is_("o.order_number", "=", "O2"))
    return q.group_by("d_dim_customer.segment").agg(revenue="SUM(o.revenue)")


def suppliers(at: str) -> DGMQuery:
    """The path ends at the table of ``supplied_by``, which holds the key of the
    supplier: only the key is asked."""
    return of("dim_product", "p", SUPPLIED).as_of(at)


@asks("VALIDITY/end-exclusive", "VALIDITY/nothing-valid")
def _(f: Fixture, at: str) -> Any:
    return suppliers(at).where(is_("p.product_id", "=", "P1")).group_by("f.supplier_id")


@asks("VALIDITY/open-bound")
def _(f: Fixture, at: str) -> Any:
    return suppliers(at).group_by("p.product_id", "f.supplier_id")


def _missing(**policy: str) -> Build:
    def build(f: Fixture, at: str) -> Any:
        q = customer_of_line(mode="AS_IS", **policy).as_of(at)
        return q.group_by(REGION).agg(revenue="SUM(o.revenue)")

    return build


BUILDERS["VALIDITY/missing-lax"] = _missing(node_resolution="LAX")
BUILDERS["VALIDITY/missing-strict"] = _missing(node_resolution="STRICT")
BUILDERS["VALIDITY/missing-unstated"] = _missing()


@asks("VALIDITY/path-condition")
def _(f: Fixture, at: str) -> Any:
    by_f1 = PathPred("p", SUPPLIED, is_("f.supplier_id", "=", "F1"), quantifier=SOME)
    return of("dim_product", "p").as_of(at).where(by_f1).group_by("p.product_id")


@asks("VALIDITY/join-at-another-instant")
def _(f: Fixture, at: str) -> Any:
    return absent("TemporalJoin: as_of states one instant for the whole query")


@asks("VALIDITY/undated-hop")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_line(line_parcels(), mode="AS_IS", node_resolution="LAX").as_of(at)
    q.group_by(REGION)
    return q.agg(revenue="SUM(o.revenue)", parcels="COUNT(s.shipment_line_id)")


# --------------------------------------------------------------------------
# Order of events, windows, changes
# --------------------------------------------------------------------------


@asks("ORDERING/event-before-event")
def _(f: Fixture, at: str) -> Any:
    later = _hop(BridgeHop, "e", "followed_by", "n", "fact_delivery_event",
                 "n.event_id = e.next_event_id")  # fmt: skip
    path = Compose(TRACKED, Repeat(later, 1, UNBOUNDED))
    ordered = AND(
        dgm.BEFORE("e.occurred_at", "n.occurred_at"),
        is_("e.status", "=", "EXCEPTION"),
        is_("n.status", "=", "DELIVERED"),
    )
    q = of("fact_shipment_line", "s").where(
        PathPred("s", path, ordered, quantifier=SOME)
    )
    return q.group_by("s.shipment_line_id")


@asks("ORDERING/intervals-meet")
def _(f: Fixture, at: str) -> Any:
    home = _hop(BridgeHop, "n", "tracked_by", "s", "fact_shipment_line",
                "s.shipment_line_id = n.shipment_line_id")  # fmt: skip
    seen = _hop(BridgeHop, "s", "tracked_by", "x", "fact_delivery_event",
                "x.shipment_line_id = s.shipment_line_id")  # fmt: skip
    q = of("fact_delivery_event", "e", FOLLOWED, home, seen)
    q.where(is_("x.status", "=", "EXCEPTION"))
    legs = ("e.occurred_at", "n.occurred_at"), ("x.occurred_at", "s.delivered_at")
    return q.where(dgm.MEETS(*legs)).group_by("e.event_id")


@asks("ORDERING/point-for-interval")
def _(f: Fixture, at: str) -> Any:
    q = of("fact_shipment_line", "s", TRACKED)
    q.where(dgm.MEETS("s.shipped_at", "e.occurred_at"))  # type: ignore[arg-type]
    return q.group_by("s.shipment_line_id")


def _window(window: Any) -> Build:
    def build(f: Fixture, at: str) -> Any:
        agg = dgm.TemporalAgg(
            "SUM", PropRef("o.revenue"), PropRef("o.ordered_at"), window
        )
        return (
            of("fact_order_line", "o").as_of(at).agg(over="PATHS", revenue=agg.to_sql())
        )

    return build


BUILDERS["TIME-WINDOW/ytd"] = _window(dgm.YTD())
BUILDERS["TIME-WINDOW/rolling"] = _window(dgm.ROLLING("30 days"))
BUILDERS["TIME-WINDOW/trailing"] = _window(dgm.TRAILING(3, "MONTH"))


@asks("DELTA/added", "DELTA/changed")
def _(f: Fixture, at: str) -> Any:
    return absent("DeltaQuery as a query: it renders a SQL comment")


# --------------------------------------------------------------------------
# Two facts
# --------------------------------------------------------------------------


def both_by_customer() -> DGMQuery:
    return of("dim_customer", "c", PLACED, RETURNED).drill_across(["o"], ["r"])


def both_by_product() -> DGMQuery:
    return of("dim_product", "p", ORDERED_IN, RETURNED_IN).drill_across(["o"], ["r"])


SUMS = {"bought": "SUM(o.revenue)", "refunded": "SUM(r.refund)"}
RATE = "COUNT(r.return_line_id) / COUNT(o.order_line_id)"


def since_april(q: DGMQuery) -> DGMQuery:
    q.where(is_("o.ordered_at", ">=", "2024-04-01"))
    return q.where(is_("r.returned_at", ">=", "2024-04-01"))


@asks("DRILL-ACROSS/aligned")
def _(f: Fixture, at: str) -> Any:
    return both_by_customer().group_by("c.customer_id").agg(**SUMS)


@asks("DRILL-ACROSS/absent-branch")
def _(f: Fixture, at: str) -> Any:
    q = since_april(both_by_customer()).group_by("c.customer_id")
    return q.agg(orders="COUNT(o.order_line_id)", **SUMS)


@asks("DRILL-ACROSS/ratio-by-zero")
def _(f: Fixture, at: str) -> Any:
    return since_april(both_by_customer()).group_by("c.customer_id").agg(rate=RATE)


@asks("DRILL-ACROSS/no-group")
def _(f: Fixture, at: str) -> Any:
    return both_by_product().agg(**SUMS)


@asks("DRILL-ACROSS/branch-filter")
def _(f: Fixture, at: str) -> Any:
    q = both_by_product().where(is_("r.returned_at", "<", "2024-03-01"))
    return q.group_by("p.product_id").agg(**SUMS)


@asks("DRILL-ACROSS/two-grains")
def _(f: Fixture, at: str) -> Any:
    q = of("dim_date", "d", ordered_on(), _hop(
        VerbHop, "d", "shipped_on", "s", "fact_shipment_line", "s.shipped_on = d.date_id"
    )).drill_across(["o"], ["s"])  # fmt: skip
    return q.group_by("d.month").agg(
        ordered="SUM(o.quantity)", shipped="SUM(s.quantity)"
    )


def ordered_on() -> Any:
    return _hop(VerbHop, "d", "ordered_on", "o", "fact_order_line",
                "o.ordered_on = d.date_id")  # fmt: skip


@asks("DRILL-ACROSS/neither-fact")
def _(f: Fixture, at: str) -> Any:
    q = both_by_customer().where(is_("c.customer_id", "=", "C4"))
    return q.group_by("c.customer_id").agg(**SUMS)


@asks("DRILL-ACROSS/two-branch-aggregate")
def _(f: Fixture, at: str) -> Any:
    return (
        both_by_product().group_by("p.product_id").agg(net="SUM(o.revenue - r.refund)")
    )


@asks("DRILL-ACROSS/two-branch-filter")
def _(f: Fixture, at: str) -> Any:
    # a ScalarPred takes a literal on its right, so a > b is written (a - b) > 0
    pair = ScalarPred(ArithExpr(PropRef("o.revenue"), "-", PropRef("r.refund")), ">", 0)
    return (
        both_by_product()
        .where(pair)
        .group_by("p.product_id")
        .agg(bought=SUMS["bought"])
    )


@asks("DRILL-ACROSS/key-of-one-branch")
def _(f: Fixture, at: str) -> Any:
    return both_by_product().group_by("o.order_number").agg(**SUMS)


@asks("DRILL-ACROSS/undeclared-branches")
def _(f: Fixture, at: str) -> Any:
    q = of("dim_product", "p", ORDERED_IN, RETURNED_IN)
    return q.group_by("p.product_id").agg(**SUMS)


@asks("DRILL-ACROSS/not-conformed")
def _(f: Fixture, at: str) -> Any:
    carries = _hop(VerbHop, "k", "carries", "s", "fact_shipment_line",
                   "s.carrier_id = k.carrier_id")  # fmt: skip
    reports = _hop(VerbHop, "k", "reports", "e", "fact_delivery_event",
                   "e.carrier_id = k.carrier_id")  # fmt: skip
    q = of("dim_carrier", "k", carries, reports).drill_across(["s"], ["e"])
    q.group_by("k.name")
    return q.agg(parcels="COUNT(s.shipment_line_id)", scans="COUNT(e.event_id)")


@asks("DRILL-ACROSS/current-region")
def _(f: Fixture, at: str) -> Any:
    return both_by_customer().as_of(at).group_by("c.region").agg(**SUMS)


@asks("DRILL-ACROSS/ranked")
def _(f: Fixture, at: str) -> Any:
    q = both_by_customer().group_by("c.customer_id").agg(rate=RATE)
    return q.window(place="RANK() OVER (ORDER BY rate DESC)")


# --------------------------------------------------------------------------
# Path predicates and NULL
# --------------------------------------------------------------------------


def who(at: str, *preds: Any) -> DGMQuery:
    q = of("dim_customer", "c").as_of(at)
    for pred in preds:
        q.where(pred)
    return q.group_by("c.customer_id")


def large(quantifier: Quantifier) -> PathPred:
    return PathPred("c", PLACED, is_("o.revenue", ">=", 60), quantifier=quantifier)


@asks("PATHPRED/exists")
def _(f: Fixture, at: str) -> Any:
    return who(at, large(SOME))


@asks("PATHPRED/forall")
def _(f: Fixture, at: str) -> Any:
    return who(at, large(EVERY))


@asks("PATHPRED/not-exists")
def _(f: Fixture, at: str) -> Any:
    late = is_("r.returned_at", ">=", "2024-04-01")
    return who(at, NOT(PathPred("c", RETURNED, late, quantifier=SOME)))


@asks("PATHPRED/not-forall")
def _(f: Fixture, at: str) -> Any:
    return who(at, NOT(large(EVERY)))


@asks("PATHPRED/no-witness")
def _(f: Fixture, at: str) -> Any:
    return who(at, is_("c.region", "=", "North"), large(EVERY))


def lines_where(phi: Any, quantifier: Quantifier = SOME, **more: Any) -> DGMQuery:
    pred = PathPred("o", FULFILLED, phi, quantifier=quantifier, **more)
    return of("fact_order_line", "o").where(pred).group_by("o.order_line_id")


@asks("PATHPRED/outer-reference")
def _(f: Fixture, at: str) -> Any:
    gap = ArithExpr(PropRef("s.quantity"), "-", PropRef("o.quantity"))
    return lines_where(ScalarPred(gap, "<", 0))


@asks("PATHPRED/no-start-qualifies")
def _(f: Fixture, at: str) -> Any:
    huge = is_("o.revenue", ">=", 1000)
    return who(at, PathPred("c", PLACED, huge, quantifier=SOME))


@asks("PATHPRED/alias-clash")
def _(f: Fixture, at: str) -> Any:
    return of("dim_customer", "c", PLACED).where(large(SOME)).group_by("c.customer_id")


@asks("PATHPRED/vacuous")
def _(f: Fixture, at: str) -> Any:
    return absent("PathPred on_empty = VACUOUS")


@asks("NULL/exists-unknown")
def _(f: Fixture, at: str) -> Any:
    return lines_where(is_("s.freight_cost", ">", 10))


@asks("NULL/forall-unknown")
def _(f: Fixture, at: str) -> Any:
    return lines_where(is_("s.freight_cost", ">=", 5), EVERY)


@asks("NULL/comparison-unknown")
def _(f: Fixture, at: str) -> Any:
    dear = is_("s.freight_cost", ">=", 5)
    q = of("fact_shipment_line", "s").where(OR(dear, NOT(dear)))
    return q.group_by("s.shipment_line_id")


@asks("NULL/is-null")
def _(f: Fixture, at: str) -> Any:
    q = of("fact_order_line", "o").path_join(FULFILLED, optional=True)
    return q.where(is_("s.shipment_line_id", "IS", None)).group_by("o.order_line_id")


@asks("NULL/equals-null")
def _(f: Fixture, at: str) -> Any:
    q = of("fact_shipment_line", "s").where(is_("s.delivered_at", "=", None))
    return q.group_by("s.shipment_line_id")


# --------------------------------------------------------------------------
# Temporal modes
# --------------------------------------------------------------------------

ONWARD = Repeat(FOLLOWED, 1, UNBOUNDED)


def scanned(name: str, op: str = "=") -> ScalarPred:
    return is_("n.status", op, name)


def _mode(quantifier: Quantifier, mode: Any, phi: Any, path: Any = ONWARD,
          picked_up: bool = True) -> Build:  # fmt: skip
    def build(f: Fixture, at: str) -> Any:
        q = of("fact_delivery_event", "e")
        if picked_up:
            q.where(is_("e.status", "=", "PICKED_UP"))
        pred = PathPred("e", path, phi, quantifier=quantifier, temporal_mode=mode)
        return q.where(pred).group_by("e.event_id")

    return build


_ON_TIME = is_("n.on_time", "=", True)
for _slug, _build in {
    "exists-eventually": _mode(SOME, EVENTUALLY, scanned("EXCEPTION")),
    "forall-eventually": _mode(EVERY, EVENTUALLY, scanned("DELIVERED")),
    "exists-globally": _mode(SOME, GLOBALLY, _ON_TIME),
    "forall-globally": _mode(EVERY, GLOBALLY, _ON_TIME, picked_up=False),
    "next": _mode(SOME, NEXT, scanned("EXCEPTION"), FOLLOWED),
    "until": _mode(SOME, UntilMode(scanned("DELIVERED")), scanned("IN_TRANSIT")),
    "once": _mode(SOME, ONCE, scanned("EXCEPTION"), picked_up=False),
    "previously": _mode(SOME, PREVIOUSLY, scanned("EXCEPTION"), FOLLOWED, False),
    "since": _mode(SOME, SinceMode(scanned("PICKED_UP")), scanned("EXCEPTION", "!="),
                   picked_up=False),
    "forall-since": _mode(EVERY, SinceMode(scanned("PICKED_UP")), scanned("IN_TRANSIT"),
                          picked_up=False),
}.items():  # fmt: skip
    BUILDERS[f"TEMPORAL-MODE/{_slug}"] = _build

ONE_UNIT = is_("s.quantity", "=", 1)


@asks("TEMPORAL-MODE/mode-after-strategy")
def _(f: Fixture, at: str) -> Any:
    return lines_where(ONE_UNIT, strategy=SHORTEST(), temporal_mode=EVENTUALLY)


def categories(low: int, high: Any, start: str = "K4") -> DGMQuery:
    q = of("dim_category", "k", Repeat(CHILD_OF, low, high))
    return q.where(is_("k.category_id", "=", start)).group_by("a.category_id")


@asks("TEMPORAL-MODE/past-without-time")
def _(f: Fixture, at: str) -> Any:
    up = PathPred("k", Repeat(CHILD_OF, 1, UNBOUNDED), is_("a.name", "=", "Shoes"),
                  quantifier=SOME, temporal_mode=ONCE)  # fmt: skip
    return of("dim_category", "k").where(up).group_by("k.category_id")


@asks("TEMPORAL-MODE/composed-repeat")
def _(f: Fixture, at: str) -> Any:
    path = Compose(TRACKED, Repeat(FOLLOWED, 0, UNBOUNDED))
    pred = PathPred("s", path, scanned("EXCEPTION"), quantifier=SOME,
                    temporal_mode=EVENTUALLY)  # fmt: skip
    return of("fact_shipment_line", "s").where(pred).group_by("s.shipment_line_id")


@asks("MONITOR/undetermined", "MONITOR/deadline-expired")
def _(f: Fixture, at: str) -> Any:
    return getattr(dgm, "Monitor", None) or absent("Monitor")


# --------------------------------------------------------------------------
# Repetition
# --------------------------------------------------------------------------


@asks("REPEAT/ancestors")
def _(f: Fixture, at: str) -> Any:
    return categories(1, UNBOUNDED)


@asks("REPEAT/exact-depth")
def _(f: Fixture, at: str) -> Any:
    return categories(2, 2)


@asks("REPEAT/zero-iterations")
def _(f: Fixture, at: str) -> Any:
    return categories(0, UNBOUNDED)


@asks("REPEAT/bounds")
def _(f: Fixture, at: str) -> Any:
    return categories(3, 2)


@asks("REPEAT/nested")
def _(f: Fixture, at: str) -> Any:
    return of("dim_category", "k", Repeat(Repeat(CHILD_OF, 1, 2), 1, UNBOUNDED))


def _backups(high: Any, mode: RepeatMode, start: bool = True) -> Build:
    def build(f: Fixture, at: str) -> Any:
        q = of("dim_warehouse", "w", Repeat(BACKED_UP, 1, high, mode=mode))
        if start:
            q.where(is_("w.warehouse_id", "=", "W1"))
        q.group_by("x.warehouse_id")
        return q.agg(over="PATHS", paths="COUNT(x.warehouse_id)")

    return build


BUILDERS["REPEAT/cycle-simple"] = _backups(UNBOUNDED, RepeatMode.SIMPLE)
BUILDERS["REPEAT/cycle-trail"] = _backups(UNBOUNDED, RepeatMode.TRAIL)
BUILDERS["REPEAT/walk-bounded"] = _backups(4, RepeatMode.WALK)
BUILDERS["REPEAT/walk-unbounded"] = _backups(UNBOUNDED, RepeatMode.WALK, False)


@asks("REPEAT/roll-up")
def _(f: Fixture, at: str) -> Any:
    product = _hop(VerbHopInverse, "o", "ordered_in", "p", "dim_product",
                   "p.product_id = o.product_id")  # fmt: skip
    own = _hop(BridgeHop, "p", "classified_in", "k", "dim_category",
               "k.category_id = p.category_id")  # fmt: skip
    q = of("fact_order_line", "o", product, own, Repeat(CHILD_OF, 0, UNBOUNDED))
    return q.group_by("a.category_id").agg(revenue="SUM(o.revenue)")


@asks("REPEAT/depth")
def _(f: Fixture, at: str) -> Any:
    q = of("dim_category", "k", Repeat(CHILD_OF, 1, UNBOUNDED, depth_alias="lvl"))
    return q.group_by("k.category_id").agg(levels="MAX(lvl)")


@asks("REPEAT/two-hop-body")
def _(f: Fixture, at: str) -> Any:
    first = _hop(BridgeHop, "k", "child_of", "m", "dim_category",
                 "m.category_id = k.parent_id")  # fmt: skip
    second = _hop(BridgeHop, "m", "child_of", "a", "dim_category",
                  "a.category_id = m.parent_id")  # fmt: skip
    q = of("dim_category", "k", Repeat(Compose(first, second), 1, UNBOUNDED))
    return q.group_by("k.category_id", "a.name")


@asks("REPEAT/hierarchy-at-instant")
def _(f: Fixture, at: str) -> Any:
    held = _hop(BridgeHop, "k", "child_of", "b", "bridge_category_parent",
                "b.category_id = k.category_id")  # fmt: skip
    parent = _hop(BridgeHop, "b", "child_of", "a", "dim_category",
                  "a.category_id = b.parent_id")  # fmt: skip
    q = of("dim_category", "k", Repeat(Compose(held, parent), 1, UNBOUNDED)).as_of(at)
    return q.where(is_("k.category_id", "=", "K4")).group_by("a.category_id")


# --------------------------------------------------------------------------
# Strategies, promotion, signatures, graph measures
# --------------------------------------------------------------------------


@asks("STRATEGY/shortest-tie")
def _(f: Fixture, at: str) -> Any:
    return lines_where(ONE_UNIT, strategy=SHORTEST())


@asks("STRATEGY/lightest-unweighted")
def _(f: Fixture, at: str) -> Any:
    return lines_where(ONE_UNIT, strategy=MIN_WEIGHT())


@asks("STRATEGY/k-zero")
def _(f: Fixture, at: str) -> Any:
    return lines_where(ONE_UNIT, strategy=K_SHORTEST(0))


def _arrived(strategy: Callable[[], Any]) -> Build:
    def build(f: Fixture, at: str) -> Any:
        pred = PathPred("s", TRACKED, is_("e.status", "=", "DELIVERED"),
                        quantifier=SOME, strategy=strategy())  # fmt: skip
        return of("fact_shipment_line", "s").where(pred).group_by("s.shipment_line_id")

    return build


BUILDERS["STRATEGY/k-shortest"] = _arrived(lambda: K_SHORTEST(2))
BUILDERS["STRATEGY/all"] = _arrived(ALL)


@asks("STRATEGY/lightest-weighted")
def _(f: Fixture, at: str) -> Any:
    def leg(near: str, held: str, far: str) -> tuple[Any, Any]:
        return (
            _hop(BridgeHop, near, "route_to", held, "bridge_warehouse_route",
                 f"{held}.from_id = {near}.warehouse_id"),
            _hop(BridgeHop, held, "route_to", far, "dim_warehouse",
                 f"{far}.warehouse_id = {held}.to_id"),
        )  # fmt: skip

    (a, b), (c, d) = leg("w", "t", "m"), leg("m", "u", "x")
    path = Compose(Compose(a, b), Compose(c, d))
    hill = PathPred("w", path, is_("m.name", "=", "Hill"), quantifier=SOME,
                    strategy=MIN_WEIGHT())  # fmt: skip
    return of("dim_warehouse", "w").where(hill).group_by("w.warehouse_id")


@asks("PROMOTE/promoted-measure")
def _(f: Fixture, at: str) -> Any:
    carrier = _hop(VerbHopInverse, "s", "carries", "k", "dim_carrier",
                   "k.carrier_id = s.carrier_id")  # fmt: skip
    pred = PathPred("o", Compose(FULFILLED, carrier), is_("k.carrier_id", "IS NOT", None),
                    quantifier=SOME, strategy=SHORTEST(), promote=True)  # fmt: skip
    q = of("fact_order_line", "o").where(pred)
    return q.group_by("k.name").agg(revenue="SUM(o.revenue)")


@asks("SIGNATURE/prefix")
def _(f: Fixture, at: str) -> Any:
    twice = dgm.SignaturePred(
        "n", ["followed_by", "followed_by"], dgm.SequenceMatch.PREFIX
    )
    return of("fact_delivery_event", "e", ONWARD).where(twice).group_by("e.event_id")


@asks("GRAPH-ALGORITHM/degree")
def _(f: Fixture, at: str) -> Any:
    degree = dgm.NodeExpr(dgm.DEGREE("IN"), "f").to_sql()
    return of("dim_supplier", "f").group_by("f.supplier_id").agg(products=degree)


@asks("GRAPH-ALGORITHM/reachable")
def _(f: Fixture, at: str) -> Any:
    under = dgm.PairExpr(dgm.REACHABLE(), "k", "a").to_sql()
    everyone = _hop(BridgeHop, "k", "child_of", "a", "dim_category", "TRUE")
    q = of("dim_category", "k", everyone).where(is_("k.category_id", "=", "K4"))
    q.where(is_("a.category_id", "!=", "K4"))
    return q.group_by("a.category_id").agg(under=under)


# --------------------------------------------------------------------------
# Bands and ranking
# --------------------------------------------------------------------------


def _band(clause: str, pred: Callable[[], Any]) -> Build:
    def build(f: Fixture, at: str) -> Any:
        q = product_lines().group_by("p.product_id").agg(revenue="SUM(o.revenue)")
        q.window(place="RANK() OVER (ORDER BY revenue DESC)")
        return getattr(q, clause)(pred())

    return build


def _any_parcel() -> PathPred:
    return PathPred("o", FULFILLED, ONE_UNIT, quantifier=SOME)


for _slug, _clause, _pred in (
    ("aggregate-in-where", "where", lambda: ScalarPred(AggRef("revenue"), ">", 100)),
    ("window-in-where", "where", lambda: ScalarPred(WinRef("place"), "<=", 2)),
    ("property-in-having", "having", lambda: is_("o.revenue", ">", 100)),
    ("path-in-having", "having", _any_parcel),
    ("window-in-having", "having", lambda: ScalarPred(WinRef("place"), "<=", 2)),
    (
        "aggregate-in-qualify",
        "qualify",
        lambda: ScalarPred(AggRef("revenue"), ">", 100),
    ),
    ("path-in-qualify", "qualify", _any_parcel),
):
    BUILDERS[f"BANDS/{_slug}"] = _band(_clause, _pred)


@asks("RANKING/top-per-group")
def _(f: Fixture, at: str) -> Any:
    q = of("dim_customer", "c", PLACED).group_by("c.customer_id", "o.order_line_id")
    q.agg(revenue="SUM(o.revenue)")
    q.window(
        place="ROW_NUMBER() OVER (PARTITION BY c.customer_id ORDER BY revenue DESC)"
    )
    return q.qualify(ScalarPred(WinRef("place"), "=", 1))


@asks("RANKING/rank-ties")
def _(f: Fixture, at: str) -> Any:
    q = of("fact_order_line", "o").where(is_("o.revenue", ">=", 60))
    q.group_by("o.order_line_id").agg(revenue="SUM(o.revenue)")
    return q.window(place="RANK() OVER (ORDER BY revenue DESC)")


@asks("RANKING/running-total")
def _(f: Fixture, at: str) -> Any:
    q = product_lines().group_by("p.product_id", "o.order_line_id")
    q.agg(revenue="SUM(o.revenue)")
    total = "SUM(revenue) OVER (PARTITION BY p.product_id ORDER BY o.order_line_id)"
    return q.window(so_far=total)


@asks("RANKING/previous-value")
def _(f: Fixture, at: str) -> Any:
    q = of("dim_date", "d", ordered_on()).group_by("d.month")
    q.agg(revenue="SUM(o.revenue)")
    return q.window(before="LAG(revenue, 1) OVER (ORDER BY d.month)")


@asks("RANKING/rank-of-aggregate")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_line().group_by(REGION).agg(revenue="SUM(o.revenue)")
    return q.window(place="RANK() OVER (ORDER BY revenue DESC)")


@asks("RANKING/consumed-alias")
def _(f: Fixture, at: str) -> Any:
    q = product_lines().group_by("p.product_id").agg(revenue="SUM(o.revenue)")
    return q.window(place="ROW_NUMBER() OVER (ORDER BY o.revenue DESC)")


@asks("RANKING/rank-without-order")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_line().group_by(REGION).agg(revenue="SUM(o.revenue)")
    return q.window(place="RANK() OVER ()")


@asks("RANKING/no-groups")
def _(f: Fixture, at: str) -> Any:
    q = customer_of_line().group_by(REGION).agg(revenue="SUM(o.revenue)")
    return q.window(part="NTILE(0) OVER (ORDER BY revenue DESC)")


# --------------------------------------------------------------------------
# Questions combined
# --------------------------------------------------------------------------


def combined(op: ComposeOp, one: DGMQuery, two: DGMQuery, on: str | None = None) -> str:
    algebra = QuestionAlgebra()
    algebra.add("q1", one)
    algebra.add("q2", two)
    algebra.compose("q1", op, "q2", name="combined", on=on)
    return algebra.to_sql("combined")


def with_fact(path: Any, *preds: Any) -> DGMQuery:
    """The customers with a fact, as a leaf of the algebra."""
    q = of("dim_customer", "c", path)
    for pred in preds:
        q.where(pred)
    return q.group_by("c.customer_id")


@asks("ALGEBRA/union")
def _(f: Fixture, at: str) -> Any:
    return combined(
        ComposeOp.UNION,
        with_fact(PLACED, is_("o.ordered_at", ">=", "2024-04-01")),
        with_fact(RETURNED, is_("r.returned_at", ">=", "2024-04-01")),
    )


@asks("ALGEBRA/intersect")
def _(f: Fixture, at: str) -> Any:
    return combined(ComposeOp.INTERSECT, with_fact(PLACED), with_fact(RETURNED))


@asks("ALGEBRA/except")
def _(f: Fixture, at: str) -> Any:
    return combined(ComposeOp.EXCEPT, with_fact(PLACED), with_fact(RETURNED))


@asks("ALGEBRA/join")
def _(f: Fixture, at: str) -> Any:
    each = product_lines().group_by("p.product_id", "p.brand")
    whole = product_lines().group_by("p.brand").agg(brand_bought="SUM(o.revenue)")
    each.agg(bought="SUM(o.revenue)")
    return combined(ComposeOp.JOIN, each, whole, "l.brand = r.brand")


@asks("ALGEBRA/disjoint")
def _(f: Fixture, at: str) -> Any:
    return combined(
        ComposeOp.INTERSECT,
        with_fact(PLACED, is_("o.unit_price", "<", 1)),
        with_fact(PLACED, is_("o.unit_price", "=", 30)),
    )


# --------------------------------------------------------------------------
# One case
# --------------------------------------------------------------------------


def _sql(fixture: Fixture, asked: Any) -> str:
    """The SQL of a query, from the entry point of the track.  A composed question
    has its own: ``QuestionAlgebra.to_sql``."""
    if isinstance(asked, str):
        return asked
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB,
                         model=fixture.model)  # type: ignore[arg-type]  # fmt: skip
    return planner.plan_query(asked).query_text


def observe(case: Case) -> Any:
    """How the runtime ends one case, on a database that no other case has seen."""
    fixture = fixtures.build(case.fixture)
    with fixture.con:
        try:
            if case.input.kind == "request":
                return _invariant(fixture, case)
            build = BUILDERS[f"{case.capability.removeprefix('SEM-')}/{case.need}"]
            at = case.reference_instant.replace(tzinfo=None).isoformat(sep=" ")
            return _run_sql(fixture, _sql(fixture, build(fixture, at)))
        except Exception as exc:
            return _refusal(exc)
