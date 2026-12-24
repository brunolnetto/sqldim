"""DGM Supervisor — ``dgm_sensitivity_sweep``: one question, many values (§12.3).

The source is a SUCCEEDED ``dgm_query``.  Its result holds the question as a
skeleton ``q`` and its parameters ``π`` (§8.15); the sweep changes one of them
and nothing else.  Every listed value is checked and priced before the gate is
asked, once, about the total cost; then the points run in the order given.

=================================  ===========================================
every point answered               SUCCEEDED, one point per listed value
the parameter is not one of ``q``  FAILED ``INVALID_ARGUMENTS``, naming those it has
a value outside its domain         FAILED ``INVALID_ARGUMENTS``, naming each one
total cost over the child budget   REJECTED ``BUDGET_REJECTED``, nothing ran
a point fails, or the time ends    that failure, with the points ``completed``
=================================  ===========================================

No value is skipped, sampled or added, and no substitution the budget allows
is applied: a sweep compares exact answers to one question.
"""

from __future__ import annotations

import asyncio
from collections.abc import Callable, Mapping, Sequence
from contextlib import AbstractContextManager
from dataclasses import dataclass, replace
from typing import Any

from sqldim.core.query.dgm.nl.pipeline import (
    BudgetDecisionModel,
    DGMRuntime,
    JobTicketModel,
)
from sqldim.core.query.dgm.nl.pipeline._execution import run_plan
from sqldim.core.query.dgm.nl.supervisor._declared_model import declared_model
from sqldim.core.query.dgm.nl.supervisor._schemas import (
    SensitivitySweepOutput,
    SweepPoint,
)
from sqldim.core.query.dgm.nl.supervisor._tool_call import (
    CallFailed,
    Opened,
    Progress,
    row_dicts,
    run_call,
)
from sqldim.core.query.dgm.nl.supervisor._tools import (
    TOOL_VERSION,
    BaseTool,
    _capability,
)
from sqldim.core.query.dgm.nl.supervisor._tools_invariants import CostNotEstimated
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    ToolCallRequest,
    ToolCallResult,
    ToolCapabilitySchema,
    ToolContext,
    ToolErrorKind,
)
from sqldim.core.query.dgm.planner._canon import canonical_hash
from sqldim.core.query.dgm.planner._gate import BudgetDecision, BudgetDecisionKind
from sqldim.core.query.dgm.planner._targets import CostEstimate, ExportPlan
from sqldim.core.query.dgm.runtime import InvalidValue, PlanRef

__all__ = ["SensitivitySweepTool"]

NAME = "dgm_sensitivity_sweep"

#: ``open_dataset`` of :mod:`sqldim.application.nl_host`, or a host's own.
DatasetHost = Callable[..., AbstractContextManager[Any]]


def _local_dataset(*args: Any, **kwargs: Any) -> AbstractContextManager[Any]:
    from sqldim.application.nl_host import open_dataset

    return open_dataset(*args, **kwargs)


# ---------------------------------------------------------------------------
# The source question
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Source:
    dataset: str
    question_key: str
    point: Mapping[str, Any]  # skeleton and parameters


def _source(call_id: str, ctx: ToolContext) -> _Source:
    result = ctx.results.get(call_id)
    if result is None or result.status is not CallStatus.SUCCEEDED:
        raise CallFailed(
            ToolErrorKind.DEPENDENCY_NOT_MET, f"{call_id!r} has no result to sweep"
        )
    if not result.data.get("question") or len(result.datasets) != 1:
        raise CallFailed(
            ToolErrorKind.INVALID_ARGUMENTS,
            f"the result of {call_id!r} does not hold a question to sweep",
        )
    data = result.data
    return _Source(result.datasets[0], data["question_key"], data["question"])


def _check_parameter(source: _Source, parameter: str) -> None:
    known = sorted(source.point["parameters"])
    if parameter not in known:
        raise CallFailed(
            ToolErrorKind.INVALID_ARGUMENTS,
            f"{parameter!r} is not a parameter of the source question",
            parameters=known,
        )


# ---------------------------------------------------------------------------
# Plans and cost
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _Planned:
    value: Any
    ref: PlanRef
    plan: ExportPlan


def _specs(
    rt: DGMRuntime, source: _Source, parameter: str, values: Sequence[Any]
) -> list[Mapping[str, object]]:
    """One question per value; every value outside the domain is named."""
    vary = rt.recommender.with_parameter
    same = vary(source.point, parameter, source.point["parameters"][parameter])
    if rt.query_dag.key_for_spec(same.spec) != source.question_key:
        raise CallFailed(
            ToolErrorKind.TOOL_FAILURE,
            "the dataset's declared model no longer gives the source question",
        )
    specs, bad = [], []
    for value in values:
        try:
            specs.append(vary(source.point, parameter, value).spec)
        except InvalidValue as exc:
            bad.append({"value": value, "reason": str(exc)})
    if bad:
        raise CallFailed(
            ToolErrorKind.INVALID_ARGUMENTS,
            f"values outside the domain of {parameter!r}: "
            f"{', '.join(repr(b['value']) for b in bad)}",
            invalid_values=bad,
        )
    return specs


async def _plans(
    rt: DGMRuntime, specs: Sequence[Mapping[str, object]], values: Sequence[Any]
) -> list[_Planned]:
    dag, out = rt.query_dag, []
    for value, spec in zip(values, specs, strict=True):
        ref = PlanRef(dag.question_key(dag.make_from_spec(spec)))
        out.append(_Planned(value, ref, dag.plan_for(ref)))
        await asyncio.sleep(0)  # a cancelled call stops here too
    return out


def _sum(parts: Sequence[int | None]) -> int | None:
    """The sum; unknown if a part is."""
    known = [p for p in parts if p is not None]
    return sum(known) if len(known) == len(parts) else None


def _total(points: Sequence[_Planned]) -> ExportPlan:
    """The first plan with the cost and the rows of all of them."""
    costs = [p.plan.cost_estimate for p in points]
    cpu = _sum([None if c is None else c.cpu_ops for c in costs])
    io = _sum([None if c is None else c.io_ops for c in costs])
    cost = None
    if cpu is not None and io is not None:
        cost = CostEstimate(cpu_ops=cpu, io_ops=io)
    return replace(
        points[0].plan,
        cost_estimate=cost,
        estimated_rows=_sum([p.plan.estimated_rows for p in points]),
    )


def _admit(rt: DGMRuntime, points: Sequence[_Planned]) -> BudgetDecision:
    """The gate's one decision, on the total cost; anything but a run is refused."""
    total = _total(points)
    decision = rt.gate.gate(total, replace(rt.budget, substitutions=frozenset()))
    if decision.kind in (BudgetDecisionKind.REJECT, BudgetDecisionKind.CLARIFY):
        cost, limit = total.cost_estimate, rt.budget.max_estimated_cost
        raise CallFailed(
            ToolErrorKind.BUDGET_REJECTED,
            getattr(decision, "reason", None)
            or "the total cost of the sweep is over its budget",
            status=CallStatus.REJECTED,
            decision=decision.kind,
            points=len(points),
            total_cost=cost and {"cpu_ops": cost.cpu_ops, "io_ops": cost.io_ops},
            budget={"cpu_ops": limit.cpu_ops, "io_ops": limit.io_ops},
        )
    return decision


# ---------------------------------------------------------------------------
# The points
# ---------------------------------------------------------------------------


async def _job(
    rt: DGMRuntime, p: _Planned, d: BudgetDecisionModel, submission: str
) -> dict[str, Any]:
    ticket = await rt.executor.submit(
        plan=p.plan,
        sink=d.sink,
        callback=d.callback,
        ttl_s=d.ttl_s,
        idempotency_key=rt.query_dag.result_key(p.ref),
        submission_id=submission,
    )
    return JobTicketModel(job_id=ticket.job_id, status=ticket.status).model_dump()


async def _run(
    rt: DGMRuntime, p: _Planned, d: BudgetDecisionModel, submission: str
) -> SweepPoint:
    rows = job = None
    if d.type is BudgetDecisionKind.ASYNC:
        job = await _job(rt, p, d, submission)
    else:
        rows = row_dicts(await run_plan(rt.executor, p.plan, d, lambda _chunk: None))
    key = p.ref.question_key
    return SweepPoint(value=p.value, question_key=key, rows=rows, job=job)


# ---------------------------------------------------------------------------
# The tool
# ---------------------------------------------------------------------------


class SensitivitySweepTool(BaseTool):
    """Contract implementation of ``dgm_sensitivity_sweep`` (D43, D53, #134)."""

    def __init__(self, *, open_dataset: DatasetHost = _local_dataset) -> None:
        self._open_dataset = open_dataset
        self._schema = _capability(NAME, available=True, version=TOOL_VERSION)

    @property
    def capability_schema(self) -> ToolCapabilitySchema:
        return self._schema

    def cost_estimate(
        self, arguments: dict[str, Any], ctx: ToolContext
    ) -> CostEstimate:
        # The plans need the dataset's statistics, so they are priced inside
        # the call, before the gate and before anything runs.
        raise CostNotEstimated(f"{NAME} is priced when the dataset is open")

    async def execute(
        self, request: ToolCallRequest, ctx: ToolContext
    ) -> ToolCallResult:
        progress = Progress()
        return await run_call(
            request, ctx, progress, self._sweep(request, ctx, progress)
        )

    async def _sweep(
        self, request: ToolCallRequest, ctx: ToolContext, progress: Progress
    ) -> tuple[SensitivitySweepOutput, BudgetDecisionKind]:
        args = request.arguments
        source = _source(args["source"], ctx)
        _check_parameter(source, args["parameter"])
        data = ctx.data.open(source.dataset)
        declared_model(data, source.dataset)
        manager = self._open_dataset(
            data, dataset=source.dataset, auth=ctx.auth, budget=ctx.budget
        )
        async with Opened(manager) as opened:
            rt, values = opened.runtime, args["values"]
            points = await _plans(
                rt, _specs(rt, source, args["parameter"], values), values
            )
            decision = BudgetDecisionModel.of(_admit(rt, points))
            done: list[SweepPoint] = []
            try:
                for i, p in enumerate(points):
                    progress.context = {
                        "completed": [d.model_dump() for d in done],
                        "stopped_at": p.value,
                    }
                    submission = canonical_hash("sweep", request.idempotency_key, i)
                    done.append(await _run(rt, p, decision, submission))
            finally:
                progress.cost = opened.observed_cost()
        output = SensitivitySweepOutput(
            source_key=source.question_key,
            parameter=args["parameter"],
            decision=decision.type.value,
            points=done,
        )
        return output, decision.type

    def explain(self, arguments: dict[str, Any]) -> str:
        return (
            f"{NAME}: answers the question of {arguments.get('source')!r} at "
            f"{arguments.get('parameter')!r} = {arguments.get('values')}, in that order"
        )
