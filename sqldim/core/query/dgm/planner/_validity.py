"""Is a :class:`DGMQuery` valid for the declared model (issue #236)?

``DGMQuery`` reads no model, so it accepts queries that §2.1, §2.4 and §5.2.2
reject.  :meth:`DGMPlanner.plan_query` with ``model=`` calls
:func:`check_query`, which raises

* :class:`InvalidQuery`, naming the rule, for a query the specification
  rejects;
* :class:`UnsupportedConstruct` for one whose validity the model does not
  decide: a relation it does not map, an annotation kind it does not declare
  (§2.6), a SUM over a product.

Without a model nothing is declared and nothing is checked.
"""

from __future__ import annotations

import copy
from typing import TYPE_CHECKING

from sqldim.core.query.dgm.model import DGMModel, NodeKind
from sqldim.core.query.dgm.planner._ir import InvalidQuery
from sqldim.core.query.dgm.planner._measures import Measures
from sqldim.core.query.dgm.planner._sql_ast import column, parse, walk
from sqldim.core.query.dgm.planner._typed_context import TypedContext

if TYPE_CHECKING:
    from sqldim.core.query.dgm.core import DGMQuery

__all__ = ["check_query"]


def check_query(q: "DGMQuery", model: DGMModel) -> "tuple[DGMQuery, list[str]]":
    """Check *q* and return the query to evaluate, with its warnings.

    The query returned is *q*, or, when its context is a constellation whose
    branches *q* does not declare, *q* with them: §5.2.2 defines its result
    as the drill-across, never as the row-to-row join.
    """
    ctx = TypedContext(q, model)
    own, shared = ctx.branches()
    out = q
    if q._branches:
        _same_branches(q, ctx, own)
    elif len(own) > 1:
        if not (q._agg_exprs or q._group_by_cols):
            raise InvalidQuery(
                "§3.2",
                "the context is a constellation, and without an aggregate or a "
                "GroupBy its result would pair facts the model does not relate",
            )
        out = copy.copy(q)
        out._branches = tuple(own)
    if len(own) > 1:
        _conformed_keys(q, ctx, own)
    measures = Measures(q, ctx)
    measures.check()
    return out, measures.warnings


def _same_branches(q: "DGMQuery", ctx: TypedContext, own: list) -> None:
    """The branches *q* declares hold the facts of the branches of its context."""
    facts = frozenset(ctx.of_kind(NodeKind.FACT))
    declared = {b & facts for b in q._branches}
    if declared != {b & facts for b in own}:
        raise InvalidQuery(
            "§5.2.2",
            f"drill_across declares the facts {_facts(declared)}, but the joins "
            f"make the fact branches {_facts(b & facts for b in own)}",
        )


def _facts(branches) -> str:
    return " | ".join(sorted(", ".join(sorted(b)) or "(none)" for b in branches))


def _conformed_keys(q: "DGMQuery", ctx: TypedContext, own: list) -> None:
    """DA2: each GroupBy key belongs to a dimension conformed for every branch."""
    types = ctx.fact_types(frozenset().union(*own))
    for key in q._group_by_cols:
        owners = {ref[0] for n in walk(parse(key)) if (ref := column(n)) is not None}
        if not all(ctx.conformed(alias or "", types) for alias in owners):
            raise InvalidQuery(
                "DA2",
                f"GroupBy key {key!r} is not an attribute of a dimension declared "
                f"Conformed for {', '.join(sorted(types))}",
            )
