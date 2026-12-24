"""Whether the readings of a question agree, and what to ask if not (D58).

The policy is in ``docs/reference/nl-interpretation-contract.md``.  Nobody is
there to pick a reading, so all of them run, under one decision of the gate.
Equal answers are an answer.  Anything else is a question back, with its
``reason``, the part it is ``about`` and the readings as ``options``.
"""

from __future__ import annotations

import json
import math
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from enum import Enum
from typing import Any

from sqldim.core.query.dgm.nl.pipeline import (
    BudgetDecisionModel,
    DGMRuntime,
    ExecutedQuery,
)
from sqldim.core.query.dgm.nl.pipeline._execution import run_plan
from sqldim.core.query.dgm.nl.pipeline._schemas import QueryCandidate, ResultPayload
from sqldim.core.query.dgm.nl.supervisor._several import (
    Planned,
    gate_together,
    plans,
    total_plan,
)
from sqldim.core.query.dgm.nl.supervisor._tool_call import CallFailed, row_dicts
from sqldim.core.query.dgm.nl.supervisor._types import CallStatus, ToolErrorKind
from sqldim.core.query.dgm.planner._gate import BudgetDecisionKind
from sqldim.core.query.dgm.runtime import UnsupportedOperation

__all__ = ["AskReason", "Table", "ask_back", "run_readings", "same_answer", "table"]

FLOAT_TOLERANCE = 1e-9
"""The same sum can be added in another order."""

#: The decisions that run a plan as it is, now.
RUNS_AS_IT_IS = frozenset(
    {
        BudgetDecisionKind.PROCEED,
        BudgetDecisionKind.STREAM,
        BudgetDecisionKind.PAGINATE,
    }
)


class AskReason(str, Enum):
    ANSWERS_DIFFER = "ANSWERS_DIFFER"
    NOT_COMPARED = "NOT_COMPARED"  # a reading is not known, or cannot be run
    TOO_EXPENSIVE = "TOO_EXPENSIVE"


_SAID = {
    AskReason.ANSWERS_DIFFER: "the question has several readings, and their answers "
    "differ",
    AskReason.NOT_COMPARED: "the question may have several readings, and not all of "
    "them could be compared",
    AskReason.TOO_EXPENSIVE: "the question has several readings, and running all of "
    "them to compare the answers is over the budget",
}


# ---------------------------------------------------------------------------
# Equal answers
# ---------------------------------------------------------------------------

#: The grouping columns, and for each row its key and its other values.
Table = tuple[tuple[str, ...], list[tuple[tuple[Any, ...], tuple[Any, ...]]]]


def table(point: Mapping[str, Any], result: ResultPayload) -> Table:
    """*result* by what its columns hold, not by how a plan names them."""
    held = point["columns"]
    keys = sorted((held[c]["key"], c) for c in result.columns if "key" in held[c])
    rest = [c for c in result.columns if "key" not in held[c]]
    rows = [
        (tuple(r[c] for _, c in keys), tuple(r[c] for c in rest))
        for r in row_dicts(result)
    ]
    return tuple(source for source, _ in keys), rows


def _equal(a: Any, b: Any) -> bool:
    if isinstance(a, float) and isinstance(b, float):
        both_nan = math.isnan(a) and math.isnan(b)
        return both_nan or math.isclose(a, b, rel_tol=FLOAT_TOLERANCE)
    return type(a) is type(b) and bool(a == b)


def same_answer(a: Table, b: Table) -> bool:
    """The same grouping columns and the same rows, in any order."""
    (keys_a, rows_a), (keys_b, rows_b) = a, b
    if keys_a != keys_b or len(rows_a) != len(rows_b):
        return False
    of_a, of_b = dict(rows_a), dict(rows_b)
    if len(of_a) != len(rows_a) or of_a.keys() != of_b.keys():
        return False  # GroupBy gives one row for each key
    return all(
        len(row) == len(of_b[key]) and all(map(_equal, row, of_b[key]))
        for key, row in of_a.items()
    )


# ---------------------------------------------------------------------------
# What to ask
# ---------------------------------------------------------------------------


def _function(point: Mapping[str, Any]) -> Any:
    return [c for c in point["columns"].values() if "key" not in c]


def _relation(point: Mapping[str, Any]) -> Any:
    return point["skeleton"][:2]  # the anchors and the Join


def _grouping(point: Mapping[str, Any]) -> Any:
    return sorted(c["key"] for c in point["columns"].values() if "key" in c)


def _value(point: Mapping[str, Any]) -> Any:
    return point["parameters"]


#: The parts of a question, in the order that decides a tie.
PARTS: dict[str, Callable[[Mapping[str, Any]], Any]] = {
    "function": _function,
    "relation": _relation,
    "grouping": _grouping,
    "value": _value,
}


def _left(part: Callable[[Mapping[str, Any]], Any], points: Sequence[Any]) -> int:
    """How many readings an answer about *part* can leave, at worst."""
    same = Counter(json.dumps(part(p), sort_keys=True, default=str) for p in points)
    return max(same.values())


def _about(readings: Sequence[QueryCandidate]) -> str | None:
    """The part whose answer leaves the fewest readings; ``None`` if none does."""
    points = [r.point for r in readings]
    if None in points:
        return None
    left = {name: _left(part, points) for name, part in PARTS.items()}
    best = min(left, key=left.__getitem__)
    return best if left[best] < len(points) else None


def ask_back(
    reason: AskReason,
    readings: Sequence[QueryCandidate],
    decision: BudgetDecisionKind | None = None,
) -> CallFailed:
    """The question back; nothing that ran is offered as an answer."""
    about = _about(readings)
    text = _SAID[reason]
    if about is not None:
        text += f"; they differ in the {about}"
    shown = {"candidate_id", "description", "cost_estimate"}
    return CallFailed(
        ToolErrorKind.NEEDS_CLARIFICATION,
        text,
        status=CallStatus.REJECTED,
        decision=decision,
        reason=reason.value,
        about=about,
        options=[r.model_dump(include=shown) for r in readings],
    )


# ---------------------------------------------------------------------------
# Running them
# ---------------------------------------------------------------------------


def _refuse_if_none_fits(rt: DGMRuntime, planned: Sequence[Planned]) -> None:
    """There is nothing to choose if each reading alone is over the budget."""
    refused = [rt.gate.gate(p.plan, rt.budget) for p in planned]
    if all(d.kind is BudgetDecisionKind.REJECT for d in refused):
        raise CallFailed(
            ToolErrorKind.BUDGET_REJECTED,
            str(getattr(refused[0], "reason", "")),
            status=CallStatus.REJECTED,
            decision=BudgetDecisionKind.REJECT,
        )


async def run_readings(
    rt: DGMRuntime, readings: Sequence[QueryCandidate], ran: list[ExecutedQuery]
) -> list[Table]:
    """The answers of all *readings* but the first, which are equal.

    The cost of every reading, the first included, is decided on before any
    runs.  Raises the question back if they cannot run or do not agree.  Each
    query is added to *ran* when it has run.
    """
    if any(r.point is None for r in readings):
        raise ask_back(AskReason.NOT_COMPARED, readings)
    try:
        planned = await plans(rt, [r.spec for r in readings])
    except UnsupportedOperation as exc:
        raise ask_back(AskReason.NOT_COMPARED, readings) from exc
    decided = gate_together(rt, total_plan(planned))
    if decided.kind is BudgetDecisionKind.REJECT:
        _refuse_if_none_fits(rt, planned)
    if decided.kind not in RUNS_AS_IT_IS:
        raise ask_back(AskReason.TOO_EXPENSIVE, readings, decided.kind)
    how = BudgetDecisionModel.of(decided)
    answers: list[Table] = []
    for reading, p in zip(readings[1:], planned[1:], strict=True):
        assert reading.point is not None
        result = await run_plan(rt.executor, p.plan, how, lambda _chunk: None)
        ran.append(ExecutedQuery.of(result))
        answers.append(table(reading.point, result))
        if not same_answer(answers[0], answers[-1]):
            raise ask_back(AskReason.ANSWERS_DIFFER, readings)
    return answers
