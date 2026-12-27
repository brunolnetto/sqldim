"""DGM Supervisor — ``dgm_correlate``: two answers side by side (§12.3).

A drill-across (§5.2.2) whose fact branches were computed by two ``dgm_query``
calls: step 1 is their results, and this tool does step 2, the FULL OUTER JOIN
on the GroupBy keys.  Each measure keeps the filters of its own question.

The declared model decides whether the two may be aligned:

* **DA1** — each question measures a fact;
* **DA2** — ``keys`` are exactly the GroupBy keys of both questions, and each is
  an attribute of a dimension declared ``Conformed`` for the facts of both;
* **DA4** — where one side has no row, its COUNT is 0 and any other measure NULL.

Anything else is refused with the rule it breaks.  No other key, grain or
dataset is tried, and nothing is read from the data.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import Any

from sqldim.core.query.dgm.annotations import Conformed
from sqldim.core.query.dgm.model import AnnotationNotDeclared, DGMModel
from sqldim.core.query.dgm.nl.supervisor._declared_model import (
    declared_model,
    undeclared_annotation,
)
from sqldim.core.query.dgm.nl.supervisor._schemas import CorrelateOutput
from sqldim.core.query.dgm.nl.supervisor._tool_call import (
    Answered,
    CallFailed,
    Progress,
    answered,
    run_call,
)
from sqldim.core.query.dgm.nl.supervisor._tools import (
    TOOL_VERSION,
    BaseTool,
    _capability,
)
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    ToolCallRequest,
    ToolCallResult,
    ToolCapabilitySchema,
    ToolContext,
    ToolErrorKind,
    zero_cost,
)
from sqldim.core.query.dgm.planner._targets import CostEstimate
from sqldim.core.query.dgm.runtime._lattice_space import fact_types

__all__ = ["CorrelateTool"]

NAME = "dgm_correlate"

Row = dict[str, Any]


def _broken(rule: str, message: str, **context: Any) -> CallFailed:
    return CallFailed(
        ToolErrorKind.INVALID_ARGUMENTS, f"{rule}: {message}", rule=rule, **context
    )


# ---------------------------------------------------------------------------
# May the two be aligned?
# ---------------------------------------------------------------------------


def _key_columns(side: Answered) -> dict[str, str]:
    """GroupBy key → the column that holds it."""
    columns = side.question["columns"].items()
    return {c["key"]: name for name, c in columns if "key" in c}


def _measure_columns(side: Answered) -> dict[str, str]:
    """Column → the aggregate function it was computed with."""
    columns = side.question["columns"].items()
    return {name: c["aggregate"] for name, c in columns if "aggregate" in c}


def _check_sides(left: Answered, right: Answered) -> None:
    if left.call_id == right.call_id:
        raise _broken("DA1", "left and right are the same result")
    if left.dataset != right.dataset:
        raise _broken(
            "DA2",
            "the results are of two datasets, and no model declares a dimension "
            "conformed across datasets",
            datasets=[left.dataset, right.dataset],
        )
    waiting = [s.call_id for s in (left, right) if s.rows is None]
    if waiting:
        raise CallFailed(
            ToolErrorKind.UNSUPPORTED,
            f"{', '.join(waiting)} was submitted as a job and has no rows yet",
        )


def _check_grain(left: Answered, right: Answered, keys: Sequence[str]) -> None:
    """``keys`` are the GroupBy keys of both: neither side is finer.

    A planner writes ``keys`` before the questions are answered, so it cannot know
    them.  If both have the same, a right call exists and the call is REJECTED: a new
    plan may name them (D72).  Code never puts them in itself.
    """
    has = {s.call_id: sorted(_key_columns(s)) for s in (left, right)}
    if any(found != sorted(keys) for found in has.values()):
        groups = (f"{c} groups by {', '.join(k) or 'nothing'}" for c, k in has.items())
        alike = has[left.call_id] == has[right.call_id] != []
        raise _broken(
            "DA2",
            "the keys must be exactly the GroupBy keys of both questions, and "
            f"{' and '.join(groups)}",
            status=CallStatus.REJECTED if alike else CallStatus.FAILED,
            keys=list(keys),
            group_by=has,
        )


def _check_conformed(
    model: DGMModel, left: Answered, right: Answered, keys: Sequence[str]
) -> None:
    facts: set[str] = set()
    for side in (left, right):
        found = fact_types(model, side.question)
        if not found:
            raise _broken("DA1", f"the question of {side.call_id!r} measures no fact")
        facts |= found
    try:
        shared = {a.dim for a in model.annotations(Conformed) if facts <= a.fact_types}
    except AnnotationNotDeclared as exc:
        raise undeclared_annotation(exc) from exc
    wrong = [k for k in keys if k.partition(".")[0] not in shared]
    if wrong:
        raise _broken(
            "DA2",
            f"{', '.join(wrong)}: not an attribute of a dimension declared Conformed "
            f"for {', '.join(sorted(facts))}",
            keys=wrong,
            facts=sorted(facts),
        )


# ---------------------------------------------------------------------------
# The join
# ---------------------------------------------------------------------------


class _Side:
    """One result as key tuple → its measures, renamed ``<call_id>.<column>``."""

    def __init__(self, side: Answered, keys: Sequence[str]) -> None:
        columns = _key_columns(side)
        self._keys = [columns[k] for k in keys]
        self._name = side.call_id
        measures = _measure_columns(side)
        self._names = {name: f"{side.call_id}.{name}" for name in measures}
        # DA4: what a key without a row here is given
        self.absent = {
            self._names[name]: 0 if fn == "COUNT" else None
            for name, fn in measures.items()
        }
        self.rows = self._by_key(side.rows or [])

    def _by_key(self, rows: Sequence[Row]) -> dict[tuple[Any, ...], Row]:
        try:
            out = {
                tuple(row[c] for c in self._keys): {
                    new: row[name] for name, new in self._names.items()
                }
                for row in rows
            }
        except KeyError as exc:
            raise CallFailed(
                ToolErrorKind.INVALID_OUTPUT,
                f"the rows of {self._name!r} have no column {exc}",
            ) from exc
        if len(out) != len(rows):
            raise CallFailed(
                ToolErrorKind.INVALID_OUTPUT, f"{self._name!r} has two rows for one key"
            )
        return out


def _align(left: _Side, right: _Side, keys: Sequence[str]) -> list[Row]:
    """FULL OUTER JOIN; a NULL key meets a NULL key, as in the planner's own."""
    order = dict.fromkeys([*left.rows, *right.rows])
    return [
        {
            **dict(zip(keys, key, strict=True)),
            **left.rows.get(key, left.absent),
            **right.rows.get(key, right.absent),
        }
        for key in order
    ]


# ---------------------------------------------------------------------------
# The tool
# ---------------------------------------------------------------------------


class CorrelateTool(BaseTool):
    """Contract implementation of ``dgm_correlate`` (D43, D54, #133)."""

    def __init__(self) -> None:
        self._schema = _capability(NAME, available=True, version=TOOL_VERSION)

    @property
    def capability_schema(self) -> ToolCapabilitySchema:
        return self._schema

    def cost_estimate(
        self, arguments: dict[str, Any], ctx: ToolContext
    ) -> CostEstimate:
        return zero_cost()  # it joins rows already delivered and runs no query

    async def execute(
        self, request: ToolCallRequest, ctx: ToolContext
    ) -> ToolCallResult:
        return await run_call(
            request, ctx, Progress(), self._correlate(request.arguments, ctx)
        )

    async def _correlate(
        self, args: dict[str, Any], ctx: ToolContext
    ) -> tuple[CorrelateOutput, None]:
        left, right = answered(args["left"], ctx), answered(args["right"], ctx)
        keys = list(dict.fromkeys(args["keys"]))
        _check_sides(left, right)
        _check_grain(left, right, keys)
        model = declared_model(ctx.data.open(left.dataset), left.dataset)
        _check_conformed(model, left, right, keys)
        rows = _align(_Side(left, keys), _Side(right, keys), keys)
        answers = {s.call_id: s.question_key for s in (left, right)}
        return CorrelateOutput(question_keys=answers, keys=keys, rows=rows), None

    def explain(self, arguments: dict[str, Any]) -> str:
        return (
            f"{NAME}: aligns the answers of {arguments.get('left')!r} and "
            f"{arguments.get('right')!r} on {arguments.get('keys')}"
        )
