"""``DGMPlanner(model=…)``: is a query valid for the declared model (#236)?

Every case is posed as a :class:`DGMQuery` over a declared model and planned.
``REJECTED`` is a rejection the planner makes by a rule of the specification;
an :class:`UnsupportedConstruct` would say that the model does not decide the
case, so it is not caught: the case then fails.

The constellations of ``drill_across`` are posed **without** declaring their
branches: the planner reads them from the model, and the plan is executed.
"""

from __future__ import annotations

from collections.abc import Callable, Mapping
from typing import Any

from sqldim.core.query.dgm import (
    BridgeHop,
    DGMPlanner,
    DGMQuery,
    PropRef,
    QueryTarget,
    ScalarPred,
    VerbHop,
    VerbHopInverse,
)
from sqldim.core.query.dgm.annotations import (
    Additivity,
    AdditivityKind,
    Conformed,
    Grain,
    GrainKind,
)
from sqldim.core.query.dgm.model import (
    DGMModel,
    EdgeKind,
    EdgeType,
    NodeKind,
    NodeTable,
    NodeType,
    PropType,
)
from sqldim.core.query.dgm.planner import ExportPlan, UnsupportedConstruct
from sqldim.core.query.dgm.preds import RawPred
from sqldim.exceptions import SemanticError
from tests.conformance.cases import Case
from tests.conformance.cases.fixtures import INPUTS
from tests.conformance.runners import REJECTED, Backend, NotExpressible
from tests.conformance.runners.duckdb_sql import create, memory_session

REAL, STRING = PropType("Real"), PropType("String")
KINDS = frozenset({"Additivity", "Conformed", "Degenerate", "FactlessFact", "Grain"})
HOPS = {"verb": VerbHop, "verb_inverse": VerbHopInverse, "bridge": BridgeHop}


def _node(name: str, kind: NodeKind, event: str | None = None, **props) -> NodeType:
    table = NodeTable(name.lower(), ("id",), {k: k for k in props}, event_time=event)
    return NodeType(name, kind, props, table)


def _model(nodes: Any, edges: Any, *sigma: Any) -> DGMModel:
    return DGMModel(tuple(nodes), tuple(edges), sigma, KINDS)


def _plan(q: DGMQuery, model: DGMModel) -> ExportPlan | str:
    planner = DGMPlanner(None, None, None, None, QueryTarget.SQL_DUCKDB, model=model)  # type: ignore[arg-type]
    try:
        return planner.plan_query(q)
    except UnsupportedConstruct:
        raise  # undecided, which is not a rejection
    except SemanticError:
        return REJECTED


def _verdict(plan: ExportPlan | str) -> str:
    if isinstance(plan, str):
        return plan
    return "VALID_WITH_WARNING" if plan.warnings else "VALID"


_AXIS = {"Branch": "a.branch", "Account": "a.id", "TIME": "b.day"}


def _additivity(case: Case) -> Any:
    """Account → AccountBalance, one row per account per day."""
    i = case.input
    if i.get("window") is not None:
        raise NotExpressible("DGMQuery has no LATEST or EARLIEST aggregate")
    sigma: list[Any] = [Grain("AccountBalance", GrainKind[i["grain"]])]
    if (kind := i.get("kind")) is not None:
        name, over = (kind, ()) if isinstance(kind, str) else kind
        sigma.append(
            Additivity("AccountBalance", "balance", AdditivityKind[name], set(over))
        )
    model = _model(
        (
            _node("Account", NodeKind.DIM, branch=STRING),
            _node("AccountBalance", NodeKind.FACT, "day", day=STRING, balance=REAL),
        ),
        (EdgeType("Account", "AccountBalance", "holds", EdgeKind.VERB),),
        *sigma,
    )
    h = VerbHop("a", "holds", "b", table="accountbalance", on="b.account_id = a.id")
    q = DGMQuery().anchor("account", "a").path_join(h)
    for axis in i.get("where_pins", ()):
        q.where(ScalarPred(PropRef(_AXIS[axis]), "=", "x"))
    q.group_by(*(_AXIS[a] for a in i.get("group_by_axes", ())))
    return _verdict(_plan(q.agg(v=f"{i['fn']}(b.balance)"), model))


def _dimension_attribute(case: Case) -> Any:
    model = _model((_node("Customer", NodeKind.DIM, age=REAL),), ())
    q = DGMQuery().anchor("customer", "c").agg(v=f"{case.input['fn']}(c.age)")
    return _verdict(_plan(q, model))


def _hop(case: Case) -> Any:
    """One hop between two of Customer, Sale and Refund."""
    kinds = {"Customer": NodeKind.DIM, "Sale": NodeKind.FACT, "Refund": NodeKind.FACT}
    edges = [EdgeType(s, t, lab, EdgeKind(k)) for k, s, lab, t in case.input["edges"]]
    model = _model((_node(n, k) for n, k in kinds.items()), edges)
    kind, start, label, end = case.input["hop"]
    h = HOPS[kind]("x", label, "y", table=end.lower(), on="y.k = x.k")
    q = DGMQuery().anchor(start.lower(), "x").path_join(h).agg(n="COUNT(y.id)")
    return _verdict(_plan(q, model))


def _constellation(*conformed: str) -> DGMModel:
    """Customer and Store with a verb edge to each of Sale and Return_ev."""
    facts = {"sale": "revenue", "return_ev": "amount"}
    nodes = [
        _node("Customer", NodeKind.DIM),
        _node("Store", NodeKind.DIM),
        *(_node(f.capitalize(), NodeKind.FACT, **{m: REAL}) for f, m in facts.items()),
    ]
    edges = [
        EdgeType(d, f.capitalize(), f"{d.lower()}_{f}", EdgeKind.VERB)
        for d in ("Customer", "Store")
        for f in facts
    ]
    names = {f.capitalize() for f in facts}
    grains = (Grain(n, GrainKind.EVENT) for n in names)
    return _model(nodes, edges, *(Conformed(d, names) for d in conformed), *grains)


_ALIAS = {"sale": "s", "return_ev": "r", "Customer": "c", "Store": "t"}


def _both_facts() -> DGMQuery:
    q = DGMQuery().anchor("customer", "c")
    for fact in ("sale", "return_ev"):
        a = _ALIAS[fact]
        q.path_join(VerbHop("c", f"customer_{fact}", a, table=fact,
                            on=f"{a}.customer_id = c.id"))  # fmt: skip
    return q


def _well_formed(case: Case) -> Any:
    i = case.input
    refs = {"sale": "s.revenue", "return_ev": "r.amount"}
    q = _both_facts()
    if "Store" in i.get("group_by_dims", ()):
        q.path_join(VerbHopInverse("s", "store_sale", "t", table="store",
                                   on="t.id = s.store_id"))  # fmt: skip
    q.group_by(*(f"{_ALIAS[d]}.id" for d in i.get("group_by_dims", ())))
    for branches in i.get("where_branches", ()):
        q.where(RawPred(" + ".join(refs[b] for b in branches) + " > 0"))
    wanted = i.get("aggregate_branches", (["sale"],))
    q.agg(**{f"v{n}": f"SUM({' + '.join(refs[b] for b in bs)})"
             for n, bs in enumerate(wanted)})  # fmt: skip
    return _verdict(_plan(q, _constellation(*i["conformed_for_all"])))


def _load(con: Any, fixture: Mapping[str, Any]) -> None:
    rows = fixture["branches"]
    keys = sorted({r["customer"] for rs in rows.values() for r in rs})
    create(con, "customer", [{"id": k} for k in keys])
    for name, rs in rows.items():
        create(con, name, [{**r, "customer_id": r["customer"]} for r in rs])


def _undeclared(case: Case) -> Any:
    """The constellation as plain joins; the planner finds its branches."""
    exprs: dict[str, str] = {}
    for name, fn, branch, prop in case.input["aggregates"]:
        exprs[name] = (
            f"{exprs[branch]} / {exprs[prop]}"
            if fn == "DIV"
            else f"{fn}({_ALIAS[branch]}.{prop or 'id'})"
        )
    q = _both_facts().group_by("c.id").agg(**exprs)
    plan = _plan(q, _constellation("Customer"))
    if isinstance(plan, str):
        return plan
    with memory_session() as con:
        _load(con, INPUTS[case.fixture])
        return sorted(tuple(r) for r in con.execute(plan.query_text).fetchall())


_RUNNERS: dict[str, Callable[[Case], Any]] = {
    "additivity": _additivity,
    "dimension_attribute": _dimension_attribute,
    "declared_hop": _hop,
    "constellation_check": _well_formed,
    "drill_across": _undeclared,
}

BACKEND = Backend(
    "dgm-planner-model",
    "DGMPlanner(model=…).plan_query(): does the declared model admit the query, and "
    "a constellation whose branches the query does not declare, executed on DuckDB",
    frozenset(_RUNNERS),
    lambda case: _RUNNERS[case.area](case),
)
