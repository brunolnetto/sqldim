"""DGM NL Interface — LangGraph state graph (§11.10).

Defines the eleven-node execution graph for the NL interface:
  Five LLM nodes (specialist Pydantic-AI agents):
    entity_resolution, temporal_classification, compositional_detection,
    candidate_ranking, explanation_rendering
  Six non-LLM nodes (pure DGM machinery):
    candidate_generation, confirmation_loop, dag_construction,
    budget_gate, execution, clarification

Routing functions:
  route_after_confirmation — confirmed / refine / more_options
  route_budget_decision    — maps BudgetDecisionKind to graph edge labels

Public factory:
  build_nl_graph(demo=True) → compiled LangGraph (checkpointed, resumable)

Fail closed (ADR 0012, ADR 0013, D47).  This graph is the heuristic path:
template or LLM-authored SQL instead of DGM synthesis (D26), six of the nine
deterministic nodes of §11.10, auto-confirmation instead of the HITL loop and
passthrough stubs when no model is given.  It is built only when the caller
selects demo mode explicitly; otherwise :func:`build_nl_graph` raises
:class:`NLPipelineUnavailable` (``NOT_IMPLEMENTED``) naming what is missing.
Every state it produces carries ``demo = True``.  A node that cannot do its
work sets ``error`` and the turn goes straight to explanation — no
placeholder query, no "no results" for a failed execution.

Observability:
  Every node is wrapped with a Logfire span that records the node name,
  the utterance being processed, and the state fields that changed.
  Call ``logfire.configure()`` before invoking the graph to ship traces.
"""

from __future__ import annotations

from collections.abc import Callable
import time
from typing import Any

import logfire
from langgraph.checkpoint.memory import MemorySaver
from langgraph.graph import END, StateGraph

from sqldim.core.query.dgm.nl._agent_types import NLInterfaceState
from sqldim.core.query.dgm.nl._node_impls import (
    LLM_NODE_NAMES,
    OPERATIONAL_NODE_NAMES,
    make_llm_nodes,
    make_operational_nodes,
)
from sqldim.core.query.dgm.planner._gate import (
    AsyncDecision,
    BudgetDecisionKind,
    ClarifyDecision,
    PaginateDecision,
    ProceedDecision,
    RejectDecision,
    RewriteDecision,
    SampleDecision,
    StreamDecision,
)

_DECISION_KIND_MAP: dict[type, str] = {
    ProceedDecision: BudgetDecisionKind.PROCEED.value,
    StreamDecision: BudgetDecisionKind.STREAM.value,
    AsyncDecision: BudgetDecisionKind.ASYNC.value,
    RewriteDecision: BudgetDecisionKind.REWRITE.value,
    SampleDecision: BudgetDecisionKind.SAMPLE.value,
    PaginateDecision: BudgetDecisionKind.PAGINATE.value,
    ClarifyDecision: BudgetDecisionKind.CLARIFY.value,
    RejectDecision: BudgetDecisionKind.REJECT.value,
}

__all__ = [
    "NLPipelineUnavailable",
    "CONTRACT_PIPELINE_MISSING",
    "route_after_confirmation",
    "route_budget_decision",
    "build_nl_graph",
]


CONTRACT_PIPELINE_MISSING: tuple[str, ...] = (
    "candidates generated from the question lattice (§8.11); only questions "
    "the host declares are offered (#143)",
    "a host that builds the DGMRuntime of a dataset — cost model, watermarks, "
    "grants — for the `sqldim nl` commands (#143)",
    "recovery evidence for checkpoint and resume after a failure (#223)",
    "status, cancellation and completion of ASYNC jobs (#224)",
)


class NLPipelineUnavailable(RuntimeError):
    """No contract answer is available through this builder (``NOT_IMPLEMENTED``).

    The §11.10 graph exists (:mod:`sqldim.core.query.dgm.nl.pipeline`), but
    what is needed to serve a question through it end to end does not.
    Raised at build time, before anything runs (ADR 0012).  ``missing``
    names each absent component.
    """

    kind = "NOT_IMPLEMENTED"

    def __init__(self, missing: tuple[str, ...] = CONTRACT_PIPELINE_MISSING) -> None:
        self.missing = missing
        super().__init__(
            "the §11.10 NL pipeline cannot serve questions yet; missing: "
            + "; ".join(missing)
            + ". Select demo mode explicitly to run the heuristic path (D47)."
        )


# ---------------------------------------------------------------------------
# Routing functions
# ---------------------------------------------------------------------------


def route_after_dag(state: NLInterfaceState) -> str:
    """A node that failed ends the turn at explanation; nothing is gated."""
    return "failed" if state.error is not None else "built"


def route_after_confirmation(state: NLInterfaceState) -> str:
    """Decide next node after the human confirmation checkpoint (§11.5).

    Returns
    -------
    "confirmed"    — user accepted a candidate → proceed to DAG construction
    "more_options" — user wants additional candidates → recommender next-step
    "refine"       — user wants to narrow the current candidate set
    """
    if state.confirmed:
        return "confirmed"
    if state.want_more_options:
        return "more_options"
    return "refine"


def route_budget_decision(state: NLInterfaceState) -> str:
    """Map the gate's BudgetDecision variant to a graph edge label (§6.3 + §11.9).

    Raises ValueError when budget_decision is None — the gate must always
    produce a decision before this router is called.
    """
    decision = state.budget_decision
    if state.error is not None and decision is None:
        return "FAILED"  # the gate could not decide (e.g. no async target)
    if decision is None:
        raise ValueError("budget_decision must be set before routing")
    label = _DECISION_KIND_MAP.get(type(decision))
    if label is None:
        raise ValueError(f"unknown BudgetDecision type: {type(decision)}")
    return label


# ---------------------------------------------------------------------------
# Logfire tracing wrapper
# ---------------------------------------------------------------------------


def _state_diff(before: NLInterfaceState, after: dict[str, Any]) -> dict[str, Any]:
    """Return only the keys in *after* whose values differ from *before*."""
    return {k: v for k, v in after.items() if getattr(before, k, object()) != v}


def _traced_node(
    name: str,
    fn: Callable[[NLInterfaceState], dict[str, Any]],
    *,
    demo: bool = True,
) -> Callable[[NLInterfaceState], dict[str, Any]]:
    """Wrap a node function with a Logfire span that records state changes."""

    def _wrapper(state: NLInterfaceState) -> dict[str, Any]:
        t0 = time.perf_counter()
        with logfire.span(
            "dgm.nl.{node}",
            node=name,
            utterance=state.utterance,
            confirmed=state.confirmed,
            candidates_count=len(state.candidates),
        ):
            result = fn(state)
            changed = _state_diff(state, result)
            if changed:
                logfire.info(
                    "dgm.nl.{node}.state_changed",
                    node=name,
                    changed_fields=list(changed.keys()),
                )
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 1)
        # Record this hop + timing for eval tracing (always appends, never replaces).
        result["visited_nodes"] = list(state.visited_nodes) + [name]
        result["node_timings"] = {**state.node_timings, name: elapsed_ms}
        result["demo"] = demo
        return result

    _wrapper.__name__ = name
    return _wrapper


# ---------------------------------------------------------------------------
# Stub node functions (replaced by specialist agents at runtime)
# ---------------------------------------------------------------------------


def _noop(state: NLInterfaceState) -> dict[str, Any]:
    """Passthrough stub of the demo graph (D47); never built outside demo mode."""
    return {}


# ---------------------------------------------------------------------------
# Graph factory
# ---------------------------------------------------------------------------


def build_nl_graph(
    checkpointer: Any = None,
    *,
    context: Any = None,
    model: Any = None,
    demo: bool = False,
) -> Any:
    """Construct and compile the eleven-node heuristic NL graph (demo, D47).

    Raises :class:`NLPipelineUnavailable` unless ``demo=True``: the §11.10
    contract graph is built by :func:`~.pipeline.build_nl_pipeline` and is not
    served from here yet (#143), and nothing selects the heuristic path on the
    caller's behalf.

    In demo mode, when *both* ``context`` and ``model`` are provided the
    five LLM nodes invoke Pydantic-AI agents; otherwise they are
    passthrough stubs.  Every resulting state carries ``demo = True``.

    Every node is wrapped with a Logfire span.  Call ``logfire.configure()``
    before invoking the graph to enable trace export.

    Parameters
    ----------
    checkpointer:
        LangGraph checkpointer for cross-turn persistence.  Defaults to
        ``MemorySaver`` (in-process; swap for Redis/SQL in production).
    context:
        Optional :class:`~sqldim.core.query.dgm.nl._agent_types.DGMContext`
        carrying the EntityRegistry, ExecutionBudget, and optional live
        graph/BDD/recommender.  Injected into specialist agents as deps.
    model:
        Pydantic-AI model name or model instance to pass to specialist
        agent factories.  ``None`` disables LLM nodes (stubs only).
    demo:
        The caller's explicit selection of the heuristic path.
    """
    if not demo:
        raise NLPipelineUnavailable()
    if checkpointer is None:
        checkpointer = MemorySaver()

    graph: StateGraph = StateGraph(NLInterfaceState)

    def _node(
        name: str, fn: Callable[[NLInterfaceState], dict[str, Any]] = _noop
    ) -> None:
        graph.add_node(name, _traced_node(name, fn))  # type: ignore[call-overload, arg-type]

    # ── LLM nodes (Pydantic-AI specialist agents) ─────────────────────────
    if context is not None and model is not None:
        for name, fn in make_llm_nodes(context, model).items():
            _node(name, fn)
    else:
        for name in LLM_NODE_NAMES:
            _node(name)

    # ── Non-LLM nodes (pure DGM machinery) ────────────────────────────────
    if context is not None:
        for name, fn in make_operational_nodes(context, model=model).items():
            _node(name, fn)
    else:
        for name in OPERATIONAL_NODE_NAMES:
            _node(name)

    # ── Linear pipeline edges ─────────────────────────────────────────────
    graph.add_edge("entity_resolution", "temporal_classification")
    graph.add_edge("temporal_classification", "compositional_detection")
    graph.add_edge("compositional_detection", "candidate_generation")
    graph.add_edge("candidate_generation", "candidate_ranking")
    graph.add_edge("candidate_ranking", "confirmation_loop")

    # ── Conditional: after confirmation (refinement cycle) ────────────────
    graph.add_conditional_edges(
        "confirmation_loop",
        route_after_confirmation,
        {
            "confirmed": "dag_construction",
            "refine": "candidate_generation",  # cycle: narrow candidate set
            "more_options": "candidate_generation",  # cycle: recommender next-step
        },
    )

    graph.add_conditional_edges(
        "dag_construction",
        route_after_dag,
        {"built": "budget_gate", "failed": "explanation_rendering"},
    )

    # ── Conditional: budget gate (8-way branch) ───────────────────────────
    graph.add_conditional_edges(
        "budget_gate",
        route_budget_decision,
        {
            "PROCEED": "execution",
            "STREAM": "execution",
            "ASYNC": "explanation_rendering",
            "REWRITE": "execution",  # the rewritten plan runs under `then`
            "SAMPLE": "execution",
            "PAGINATE": "execution",
            "CLARIFY": "clarification",
            "REJECT": "explanation_rendering",
            "FAILED": "explanation_rendering",
        },
    )

    graph.add_edge("execution", "explanation_rendering")  # errors included
    graph.add_edge("explanation_rendering", END)
    graph.add_edge("clarification", "explanation_rendering")  # back to caller

    graph.set_entry_point("entity_resolution")

    return graph.compile(checkpointer=checkpointer)
