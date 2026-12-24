"""The fourteen nodes of §11.10: five agent calls, nine deterministic steps.

A node takes the validated state and a :class:`NodeContext` and returns the
fields it changes.  It raises on failure; the graph (:mod:`._graph`) turns the
recorded kinds into the state's typed ``error``.
"""

from __future__ import annotations

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from langgraph.types import interrupt
from pydantic import ValidationError

from sqldim.core.query.dgm.nl.pipeline._agents import NLAgents, run_agent
from sqldim.core.query.dgm.nl.pipeline._errors import ExecutionFailed
from sqldim.core.query.dgm.nl.pipeline._runtime import DGMRuntime
from sqldim.core.query.dgm.nl.pipeline._schemas import (
    BudgetDecisionModel,
    JobTicketModel,
    NLInterfaceState,
    OptionSet,
    PlanRefModel,
    QueryCandidate,
    ResultPayload,
    Selection,
)
from sqldim.core.query.dgm.planner._canon import canonical_hash
from sqldim.core.query.dgm.planner._gate import (
    BudgetDecision,
    BudgetDecisionKind,
    RewriteDecision,
    SampleDecision,
)
from sqldim.core.query.dgm.planner._ir import PlanIRError
from sqldim.core.query.dgm.planner._targets import ExportPlan
from sqldim.core.query.dgm.runtime import (
    ExecutionResult,
    InvalidRuntimeArgument,
    NoCandidates,
    NotImplementedCapability,
    RuntimeAPIError,
    UnsupportedOperation,
)

__all__ = ["MAX_GATE_ROUNDS", "PAGE_K", "NodeContext"]

MAX_GATE_ROUNDS = 5
"""Budget-gate evaluations per conversation turn."""
PAGE_K = 5
"""Candidates per page."""
STOP_EVERY_S = 0.05
STOP_ATTEMPTS = 100
"""How often, and how many times, a cancelled statement is interrupted."""

Update = dict[str, Any]


@dataclass(frozen=True)
class NodeContext:
    runtime: DGMRuntime
    agents: NLAgents
    agent_timeout_s: float
    emit: Callable[[Any], None]  # LangGraph's custom stream
    thread_key: str


# ---------------------------------------------------------------------------
# Agent nodes (5)
# ---------------------------------------------------------------------------

#: What a new turn, or a refinement, discards: everything derived from the text.
_DERIVED: tuple[str, ...] = (
    "entity_result",
    "temporal_result",
    "compositional",
    "options",
    "option_page",
    "selection_error",
    "selected",
    "plan",
    "budget_decision",
)
_PER_TURN: tuple[str, ...] = _DERIVED + (
    "selection",
    "invalid_picks",
    "gate_rounds",
    "job",
    "submission_error",
    "final_result",
    "explanation",
    "follow_up_suggestions",
    "error",
)


def _defaults(names: tuple[str, ...]) -> Update:
    fields = NLInterfaceState.model_fields
    return {n: fields[n].get_default(call_default_factory=True) for n in names}


async def entity_resolution(s: NLInterfaceState, c: NodeContext) -> Update:
    """Agent 1.  On a thread that already holds a turn, starts a new one."""
    update: Update = {}
    version = s.utterance_version
    if s.holds_a_turn:
        version += 1
        update = {**_defaults(_PER_TURN), "utterance_version": version}
    out = await run_agent(c.agents.entity, s.utterance, c.runtime, c.agent_timeout_s)
    stamped = out.model_copy(update={"utterance_version": version})
    return {**update, "entity_result": stamped}


async def temporal_classification(s: NLInterfaceState, c: NodeContext) -> Update:
    out = await run_agent(c.agents.temporal, s.utterance, c.runtime, c.agent_timeout_s)
    stamp = {"utterance_version": s.utterance_version}
    return {"temporal_result": out.model_copy(update=stamp)}


async def compositional_detection(s: NLInterfaceState, c: NodeContext) -> Update:
    agent = c.agents.compositional
    out = await run_agent(agent, s.utterance, c.runtime, c.agent_timeout_s)
    stamp = {"utterance_version": s.utterance_version}
    return {"compositional": out.model_copy(update=stamp)}


async def candidate_ranking(s: NLInterfaceState, c: NodeContext) -> Update:
    """Agent 4 reorders; anything but a permutation keeps the recommender's order."""
    assert s.options is not None
    by_id = {q.candidate_id: q for q in s.options.items}
    shown = {i: q.description for i, q in by_id.items()}
    prompt = f"Utterance: {s.utterance}\nCandidates: {json.dumps(shown)}"
    out = await run_agent(c.agents.ranking, prompt, c.runtime, c.agent_timeout_s)
    if sorted(out.order) != sorted(by_id):
        return {}
    items = [by_id[i] for i in out.order]
    return {"options": _next_options(s, c, s.options.kind, items)}


def _decomposition(s: NLInterfaceState, c: NodeContext) -> Update:
    if s.plan is None:
        return {"decomposition": None}
    try:
        d = c.runtime.query_dag.decompose_by_key(s.plan.question_key)
    except (RuntimeAPIError, PlanIRError) as exc:
        return {"decomposition": None, "decomposition_unavailable": str(exc)}
    return {"decomposition": d.to_dict()}


def _facts(s: NLInterfaceState, c: NodeContext) -> Update:
    decision, result = s.budget_decision, s.final_result
    return {
        "utterance": s.utterance,
        "outcome": s.outcome.value,
        "error": s.error and s.error.model_dump(),
        "unresolved_terms": s.entity_result.unresolved if s.entity_result else [],
        "selection_error": s.selection_error,
        "question": s.selected and s.selected.description,
        "decision": decision and decision.model_dump(mode="json", exclude_none=True),
        "job": s.job and s.job.model_dump(),
        "submission_error": s.submission_error,
        "result": result
        and {
            "columns": result.columns,
            "row_count": len(result.rows),
            "warning": result.warning,
        },
        **_decomposition(s, c),
    }


async def explanation_rendering(s: NLInterfaceState, c: NodeContext) -> Update:
    prompt = json.dumps(_facts(s, c))
    agent = c.agents.explanation
    out = await run_agent(agent, prompt, c.runtime, c.agent_timeout_s)
    return {
        "explanation": out.explanation,
        "follow_up_suggestions": out.follow_up_suggestions,
    }


# ---------------------------------------------------------------------------
# Deterministic nodes (9)
# ---------------------------------------------------------------------------


def _next_options(
    s: NLInterfaceState, c: NodeContext, kind: str, items: list[QueryCandidate]
) -> OptionSet:
    return OptionSet.model_validate(
        {
            "version": s.options.version + 1 if s.options else 1,
            "kind": kind,
            "items": items,
            "schema_version": c.runtime.query_dag.schema_version,
        }
    )


def _check_grounding(s: NLInterfaceState) -> None:
    """Refuse results that were not derived from the current utterance (§11.5)."""
    results = (s.entity_result, s.temporal_result, s.compositional)
    if any(r is None or r.utterance_version != s.utterance_version for r in results):
        raise InvalidRuntimeArgument(
            f"candidate generation needs the three results of utterance version "
            f"{s.utterance_version}"
        )


async def candidate_generation(s: NLInterfaceState, c: NodeContext) -> Update:
    _check_grounding(s)
    try:
        found = c.runtime.recommender.top_k_candidates(
            entity_result=s.entity_result,
            temporal_result=s.temporal_result,
            compositional=s.compositional,
            k=PAGE_K,
            page=s.option_page,
        )
    except NoCandidates:
        if s.option_page == 0 or s.options is None:
            raise
        return {  # past the last page: the current list is shown again
            "option_page": s.option_page - 1,
            "selection": None,
            "selection_error": "There are no more options for this question.",
        }
    items = [QueryCandidate.of(q) for q in found]
    return {
        "options": _next_options(s, c, "candidates", items),
        "selection": None,
        "selection_error": None,
    }


def _rejected(s: NLInterfaceState, message: str) -> Update:
    return {
        "selection": None,
        "selected": None,
        "invalid_picks": s.invalid_picks + 1,
        "selection_error": message,
    }


async def confirmation_loop(s: NLInterfaceState, c: NodeContext) -> Update:
    """Show the option set and wait; nothing runs until the user picks (§11.5)."""
    options = s.options
    assert options is not None
    shown = {"candidate_id", "description", "cost_estimate", "kind", "warning"}
    answer = interrupt(
        {
            "type": options.kind,
            "option_set_version": options.version,
            "options": [q.model_dump(include=shown) for q in options.items],
            "error": s.selection_error,
            "prompt": "Pick one by candidate_id, send new text to refine, "
            "or ask for more.",
        }
    )
    try:
        sel = Selection.model_validate(answer)
    except ValidationError as exc:
        reasons = "; ".join(e["msg"] for e in exc.errors())
        return _rejected(s, f"That answer is not valid: {reasons}")
    picked = None
    if sel.action == "select":
        if sel.option_set_version == options.version:
            picked = options.get(sel.candidate_id)
        if picked is None:  # stale version or unknown id
            return _rejected(s, "That option is not in the list currently shown.")
    return {
        "selection": sel,
        "selected": picked,
        "selection_error": None,
        "invalid_picks": 0,
    }


async def apply_refinement(s: NLInterfaceState, c: NodeContext) -> Update:
    assert s.selection is not None
    if s.selection.action == "more":
        return {"option_page": s.option_page + 1}
    return {
        **_defaults(_DERIVED),
        "utterance": s.selection.text,
        "utterance_version": s.utterance_version + 1,
    }


async def dag_construction(s: NLInterfaceState, c: NodeContext) -> Update:
    assert s.selected is not None and s.options is not None
    dag = c.runtime.query_dag
    if s.options.schema_version != dag.schema_version:
        raise InvalidRuntimeArgument(
            "the options were shown under another schema version; ask again"
        )
    node = dag.make_from_spec(s.selected.spec)
    return {"plan": PlanRefModel(question_key=dag.question_key(node))}


def _with_rule(ref: PlanRefModel, rule: str) -> PlanRefModel:
    rules = [*ref.applied_rewrites, rule]
    return PlanRefModel(
        question_key=ref.question_key, plan_version=len(rules), applied_rewrites=rules
    )


def _check_rebuildable(d: BudgetDecision, ref: PlanRefModel, c: NodeContext) -> None:
    """The plan the gate decided on must be the one ``PlanRef`` rebuilds.

    Later steps see only the reference, so a decision about another plan would
    otherwise execute something the gate did not admit.
    """
    if isinstance(d, SampleDecision):
        raise NotImplementedCapability(
            "a PlanRef cannot carry a sampled plan yet; the query is not run "
            "unsampled in its place"
        )
    if isinstance(d, RewriteDecision):
        rebuilt = c.runtime.query_dag.plan_for(_with_rule(ref, d.substitution.value))
        if rebuilt.query_text != d.plan.query_text:
            raise UnsupportedOperation(
                f"rewrite {d.substitution.value} rebuilds a plan other than the one "
                "the gate admitted"
            )


async def budget_gate(s: NLInterfaceState, c: NodeContext) -> Update:
    if s.gate_rounds >= MAX_GATE_ROUNDS:
        reason = "No executable form found after the allowed number of attempts."
        rejected = BudgetDecisionModel(type=BudgetDecisionKind.REJECT, reason=reason)
        return {"budget_decision": rejected}
    assert s.plan is not None
    rt = c.runtime
    decision = rt.gate.gate(rt.query_dag.plan_for(s.plan), rt.budget)
    _check_rebuildable(decision, s.plan, c)
    return {
        "gate_rounds": s.gate_rounds + 1,
        "budget_decision": BudgetDecisionModel.of(decision),
    }


async def apply_rewrite(s: NLInterfaceState, c: NodeContext) -> Update:
    """Record the rule; the rewritten plan is delivered without a second gate."""
    assert s.plan is not None and s.budget_decision is not None
    assert s.budget_decision.rewrite_rule is not None
    return {"plan": _with_rule(s.plan, s.budget_decision.rewrite_rule)}


def _submission_id(s: NLInterfaceState, c: NodeContext) -> str:
    """The same for every repetition of this step, and for no other step."""
    assert s.plan is not None
    step = (c.thread_key, s.utterance_version, s.gate_rounds)
    rules = tuple(s.plan.applied_rewrites)
    return canonical_hash("nl_submission", *step, s.plan.question_key, rules)


async def enqueue_async(s: NLInterfaceState, c: NodeContext) -> Update:
    """Submit the job; a refusal is reported and never becomes a synchronous run."""
    d, dag = s.budget_decision, c.runtime.query_dag
    assert s.plan is not None and d is not None
    try:
        ticket = await c.runtime.executor.submit(
            plan=dag.plan_for(s.plan),
            sink=d.sink,
            callback=d.callback,
            ttl_s=d.ttl_s,
            idempotency_key=dag.result_key(s.plan),
            submission_id=_submission_id(s, c),
        )
    except (RuntimeAPIError, PlanIRError) as exc:
        return {"job": None, "submission_error": str(exc)}
    accepted = JobTicketModel(job_id=ticket.job_id, status=ticket.status)
    return {"job": accepted, "submission_error": None}


def _drain(result: ExecutionResult, emit: Callable[[Any], None]) -> list[list[Any]]:
    """Every row of *result*; chunks are also emitted as they are fetched."""
    if result.chunks is None:
        return [list(r) for r in result.rows or []]
    rows: list[list[Any]] = []
    for i, chunk in enumerate(result.chunks):
        part = [list(r) for r in chunk]
        emit({"type": "rows", "chunk": i, "columns": result.columns, "rows": part})
        rows += part
    return rows


def _execute(plan: ExportPlan, d: BudgetDecisionModel, c: NodeContext) -> ResultPayload:
    try:
        result = c.runtime.executor.run(plan, d.runs_as, page_size=d.page_size)
        rows = _drain(result, c.emit)
    except (RuntimeAPIError, PlanIRError):
        raise
    except Exception as exc:  # noqa: BLE001 — the backend's own error types
        raise ExecutionFailed(f"{type(exc).__name__}: {exc}") from exc
    return ResultPayload.model_validate(
        {
            "mode": result.mode,
            "columns": list(result.columns),
            "rows": rows,
            "chunk_size": result.chunk_size,
        }
    )


async def _stop(work: asyncio.Future[Any], c: NodeContext) -> None:
    """Interrupt the backend until the thread of *work* has ended.

    An interrupt sent before the statement starts is lost, so it is repeated.
    """
    for _ in range(STOP_ATTEMPTS):
        c.runtime.executor.cancel()
        done, _pending = await asyncio.wait({work}, timeout=STOP_EVERY_S)
        if done:
            work.exception()  # the interruption itself; the turn is over
            return


async def execution(s: NLInterfaceState, c: NodeContext) -> Update:
    d = s.budget_decision
    assert s.plan is not None and d is not None
    plan = c.runtime.query_dag.plan_for(s.plan)
    work = asyncio.ensure_future(asyncio.to_thread(_execute, plan, d, c))
    try:
        payload = await asyncio.shield(work)
    except asyncio.CancelledError:
        await _stop(work, c)  # the thread outlives the task (§11.10)
        raise
    warnings = [d.warning, s.selected.warning if s.selected else None]
    text = " ".join(w for w in warnings if w)
    return {"final_result": payload.model_copy(update={"warning": text or None})}


async def clarification(s: NLInterfaceState, c: NodeContext) -> Update:
    assert s.plan is not None
    rt = c.runtime
    found = rt.recommender.clarification_options(s.plan, budget=rt.budget)
    items = [QueryCandidate.of(q) for q in found]
    return {
        "options": _next_options(s, c, "clarifications", items),
        "selection": None,
        "selection_error": None,
    }
