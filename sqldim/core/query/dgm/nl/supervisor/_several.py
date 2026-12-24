"""Several questions under one decision of the gate (§6.3, D53, D58).

``dgm_sensitivity_sweep`` runs one question at many values and ``dgm_query``
runs the readings of one question.  Both price all the plans before any runs.
"""

from __future__ import annotations

import asyncio
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace

from sqldim.core.query.dgm.nl.pipeline import DGMRuntime
from sqldim.core.query.dgm.planner._gate import BudgetDecision
from sqldim.core.query.dgm.planner._targets import CostEstimate, ExportPlan
from sqldim.core.query.dgm.runtime import PlanRef

__all__ = ["Planned", "gate_together", "plans", "total_plan"]


@dataclass(frozen=True)
class Planned:
    ref: PlanRef
    plan: ExportPlan


async def plans(rt: DGMRuntime, specs: Sequence[Mapping[str, object]]) -> list[Planned]:
    dag, out = rt.query_dag, []
    for spec in specs:
        ref = PlanRef(dag.question_key(dag.make_from_spec(spec)))
        out.append(Planned(ref, dag.plan_for(ref)))
        await asyncio.sleep(0)  # a cancelled call stops here too
    return out


def _sum(parts: Sequence[int | None]) -> int | None:
    """The sum; unknown if a part is."""
    known = [p for p in parts if p is not None]
    return sum(known) if len(known) == len(parts) else None


def total_plan(planned: Sequence[Planned]) -> ExportPlan:
    """The first plan with the cost and the rows of all of them."""
    costs = [p.plan.cost_estimate for p in planned]
    cpu = _sum([None if c is None else c.cpu_ops for c in costs])
    io = _sum([None if c is None else c.io_ops for c in costs])
    cost = None
    if cpu is not None and io is not None:
        cost = CostEstimate(cpu_ops=cpu, io_ops=io)
    return replace(
        planned[0].plan,
        cost_estimate=cost,
        estimated_rows=_sum([p.plan.estimated_rows for p in planned]),
    )


def gate_together(rt: DGMRuntime, total: ExportPlan) -> BudgetDecision:
    """The gate's one decision for all; no plan is replaced by another."""
    return rt.gate.gate(total, replace(rt.budget, substitutions=frozenset()))
