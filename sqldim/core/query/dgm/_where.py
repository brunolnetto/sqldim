"""The Where condition of a query, and the refusals that its SQL can raise."""

from __future__ import annotations

from collections.abc import Iterable
from typing import Any

from sqldim.core.query.dgm._dim_joins import DimJoin, dim_join_steps
from sqldim.core.query.dgm._entities import entity_conflict
from sqldim.core.query.dgm._missing_version import guarded_where, missing_version
from sqldim.core.query.dgm.preds import AND
from sqldim.exceptions import SemanticError

__all__ = ["conjuncts", "typed_refusal", "where_sql"]


def conjuncts(pred: object) -> list[Any]:
    """The conditions that a Where predicate joins with AND."""
    if pred is None:
        return []
    if isinstance(pred, AND):
        return [c for p in pred.preds for c in conjuncts(p)]
    return [pred]


def where_sql(
    pred: Any, joins: Iterable[DimJoin], anchor_alias: str, as_of: str | None
) -> str | None:
    """The condition *pred*, with the check of each dimension join (§2.5)."""
    steps = [st for j in joins for st in dim_join_steps(j, anchor_alias, as_of)]
    guards = [st.guard for st in steps if st.guard is not None]
    if not guards:
        return None if pred is None else pred.to_sql()
    return guarded_where([f"({c.to_sql()})" for c in conjuncts(pred)], guards)


def typed_refusal(exc: BaseException) -> SemanticError | None:
    """The typed error of a refusal that the emitted SQL raises, if it is one."""
    return entity_conflict(exc) or missing_version(exc)
