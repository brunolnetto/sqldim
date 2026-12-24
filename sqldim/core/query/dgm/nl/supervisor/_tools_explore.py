"""DGM Supervisor — ``dgm_explore_from``: the questions one move away (§12.3).

The source is a SUCCEEDED ``dgm_query``.  Its neighbours are the four structural
moves of §8.16.6 from its skeleton, each a member of ``Q_valid``; no other
question is suggested, and none is run.

=================================  ===========================================
neighbours to offer                SUCCEEDED, cheapest first, then by key
no valid neighbour                 SUCCEEDED, no suggestion
valid neighbours, none with a plan FAILED ``UNSUPPORTED``, with their number
=================================  ===========================================

A move that adds a filter leaves its value open (``needs``): only the user has
it, so such a suggestion has no cost and comes last.
"""

from __future__ import annotations

import asyncio
import json
from contextlib import AbstractContextManager
from typing import Any

from sqldim.core.query.dgm.lattice import Skeleton
from sqldim.core.query.dgm.nl.supervisor._declared_model import declared_model
from sqldim.core.query.dgm.nl.supervisor._schemas import ExploreFromOutput, Suggestion
from sqldim.core.query.dgm.nl.supervisor._tool_call import (
    Answered,
    CallFailed,
    DatasetHost,
    Progress,
    answered,
    local_dataset,
    run_call,
)
from sqldim.core.query.dgm.nl.supervisor._tools import (
    TOOL_VERSION,
    BaseTool,
    _capability,
)
from sqldim.core.query.dgm.nl.supervisor._tools_lattice import SkeletonIndex
from sqldim.core.query.dgm.nl.supervisor._types import (
    ToolCallRequest,
    ToolCallResult,
    ToolCapabilitySchema,
    ToolContext,
    ToolErrorKind,
    zero_cost,
)
from sqldim.core.query.dgm.planner._targets import CostEstimate
from sqldim.core.query.dgm.runtime import Neighbour, Neighbourhood

__all__ = ["ExploreFromTool"]

NAME = "dgm_explore_from"


def _reason(n: Neighbour, source_cost: float | None) -> str:
    if n.needs:
        return f"valid once {', '.join(n.needs)} has a value, which only you can state"
    text = f"valid, estimated cost {n.cost_estimate:g}"
    return text if source_cost is None else f"{text} (the source: {source_cost:g})"


def _suggestion(n: Neighbour, source_cost: float | None) -> Suggestion:
    return Suggestion(
        question_key=n.question_key,
        question=n.description,
        move=n.move,
        skeleton=n.skeleton,
        parameters=dict(n.parameters),
        needs=list(n.needs),
        cost_estimate=n.cost_estimate,
        reason=_reason(n, source_cost),
    )


def _explore(manager: AbstractContextManager[Any], source: Answered) -> Neighbourhood:
    """Open the dataset, find and price the neighbours, and close it.

    It runs in a worker thread: a wide schema has thousands of neighbours.  If
    the call ends first, the thread still closes the dataset.
    """
    with manager as opened:
        runtime = opened.runtime
        found: Neighbourhood = runtime.recommender.explore(source.question)
        key = runtime.query_dag.key_for_spec(found.source.spec)
    if key != source.question_key:
        raise CallFailed(
            ToolErrorKind.TOOL_FAILURE,
            "the dataset's declared model no longer gives the source question",
        )
    if found.not_offered and not found.neighbours:
        raise CallFailed(
            ToolErrorKind.UNSUPPORTED,
            f"the question has {found.not_offered} valid neighbours, and none of "
            "them has a plan in this build",
            not_offered=found.not_offered,
        )
    return found


class ExploreFromTool(BaseTool):
    """Contract implementation of ``dgm_explore_from`` (D43, D55, #133)."""

    def __init__(
        self,
        *,
        index: SkeletonIndex | None = None,
        open_dataset: DatasetHost = local_dataset,
    ) -> None:
        self._index = index if index is not None else SkeletonIndex()
        self._open_dataset = open_dataset
        self._schema = _capability(NAME, available=True, version=TOOL_VERSION)

    @property
    def capability_schema(self) -> ToolCapabilitySchema:
        return self._schema

    def cost_estimate(
        self, arguments: dict[str, Any], ctx: ToolContext
    ) -> CostEstimate:
        return zero_cost()  # it plans the neighbours and runs no query

    async def execute(
        self, request: ToolCallRequest, ctx: ToolContext
    ) -> ToolCallResult:
        return await run_call(
            request, ctx, Progress(), self._suggest(request.arguments, ctx)
        )

    async def _suggest(
        self, args: dict[str, Any], ctx: ToolContext
    ) -> tuple[ExploreFromOutput, None]:
        source = answered(args["source"], ctx)
        data = ctx.data.open(source.dataset)
        declared_model(data, source.dataset)
        manager = self._open_dataset(
            data, dataset=source.dataset, auth=ctx.auth, budget=ctx.budget
        )
        found = await asyncio.to_thread(_explore, manager, source)
        offered = found.neighbours[: args["limit"]]
        suggestions = [_suggestion(n, found.source_cost) for n in offered]
        for s in suggestions:  # a key can be looked up once it was given out
            self._index.put(s.question_key, Skeleton.from_json(json.dumps(s.skeleton)))
        output = ExploreFromOutput(
            source_key=source.question_key,
            suggestions=suggestions,
            complete=len(offered) == len(found.neighbours),
            not_offered=found.not_offered,
        )
        return output, None

    def explain(self, arguments: dict[str, Any]) -> str:
        return (
            f"{NAME}: the valid questions one structural move from the question of "
            f"{arguments.get('source')!r}, at most {arguments.get('limit')}"
        )
