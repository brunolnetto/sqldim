"""The §11.10 topology as data: components, their contracts, and edges.

:func:`~._graph.build_nl_pipeline` assembles the graph from these tables, and
the traceability page ``docs/reference/nl-pipeline.md`` is generated from them,
so neither can describe a node the other does not have.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from enum import Enum
from typing import Any, Literal

from pydantic import BaseModel

from sqldim.core.query.dgm.nl.pipeline import _nodes as n
from sqldim.core.query.dgm.nl.pipeline import _schemas as m

__all__ = [
    "BRANCHES",
    "COMPONENTS",
    "Component",
    "EDGES",
    "ENTRY",
    "FAILURE_NODE",
    "MAX_INVALID_PICKS",
    "Stage",
]

MAX_INVALID_PICKS = 3
"""Consecutive invalid selections before the turn is given up."""

ENTRY = "entity_resolution"
FAILURE_NODE = "explanation_rendering"

NodeFn = Callable[[m.NLInterfaceState, n.NodeContext], Awaitable[dict[str, Any]]]
Router = Callable[[m.NLInterfaceState], str]


class Stage(str, Enum):
    """What a node is for: the part of a turn that its failure belongs to."""

    GROUNDING = "GROUNDING"  # the words, mapped to the model
    INTERPRETATION = "INTERPRETATION"  # the readings, and which one is meant
    CONSTRUCTION = "CONSTRUCTION"  # the plan, and whether it fits the budget
    EXECUTION = "EXECUTION"
    ANSWER = "ANSWER"  # the result, put into words


@dataclass(frozen=True)
class Component:
    """One node: its callable and the state it needs, writes and produces.

    ``needs`` are the state fields that must be set when the node starts;
    ``writes`` are the only fields it may change (besides ``error``);
    ``schema`` validates what it produces.
    """

    stage: Stage
    kind: Literal["agent", "deterministic"]
    fn: NodeFn
    needs: tuple[str, ...]
    writes: tuple[str, ...]
    schema: type[BaseModel]
    agent: str | None = None

    @property
    def name(self) -> str:
        return self.fn.__name__  # type: ignore[attr-defined, ty:missing-attribute]


def _agent(
    agent: str,
    stage: Stage,
    fn: NodeFn,
    needs: tuple[str, ...],
    writes: tuple[str, ...],
    schema: Any,
) -> Component:
    return Component(stage, "agent", fn, needs, writes, schema, agent)


def _step(
    stage: Stage,
    fn: NodeFn,
    needs: tuple[str, ...],
    writes: tuple[str, ...],
    schema: Any,
) -> Component:
    return Component(stage, "deterministic", fn, needs, writes, schema)


_OFFER = ("options", "option_page", "selection", "selection_error")

_ALL: tuple[Component, ...] = (
    # Agent nodes (5)
    _agent(
        "entity",
        Stage.GROUNDING,
        n.entity_resolution,
        ("utterance",),
        ("utterance_version", *n._PER_TURN),
        m.EntityResolutionResult,
    ),
    _agent(
        "temporal",
        Stage.INTERPRETATION,
        n.temporal_classification,
        ("entity_result",),
        ("temporal_result",),
        m.TemporalClassificationResult,
    ),
    _agent(
        "compositional",
        Stage.INTERPRETATION,
        n.compositional_detection,
        ("temporal_result",),
        ("compositional",),
        m.CompositionalDetectionResult,
    ),
    _agent(
        "ranking",
        Stage.INTERPRETATION,
        n.candidate_ranking,
        ("options",),
        ("options",),
        m.CandidateRankingResult,
    ),
    _agent(
        "explanation",
        Stage.ANSWER,
        n.explanation_rendering,
        ("utterance",),
        ("explanation", "follow_up_suggestions"),
        m.ExplanationRenderResult,
    ),
    # Deterministic nodes (10)
    _step(
        Stage.GROUNDING,
        n.term_clarification,
        ("entity_result",),
        ("utterance", "utterance_version", "invalid_picks", *n._DERIVED),
        m.Selection,
    ),
    _step(
        Stage.INTERPRETATION,
        n.candidate_generation,
        ("entity_result", "temporal_result", "compositional"),
        _OFFER,
        m.OptionSet,
    ),
    _step(
        Stage.INTERPRETATION,
        n.confirmation_loop,
        ("options",),
        ("selection", "selected", "selection_error", "invalid_picks"),
        m.Selection,
    ),
    _step(
        Stage.INTERPRETATION,
        n.apply_refinement,
        ("selection",),
        ("utterance", "utterance_version", *n._DERIVED),
        m.NLInterfaceState,
    ),
    _step(
        Stage.CONSTRUCTION, n.dag_construction, ("selected",), ("plan",), m.PlanRefModel
    ),
    _step(
        Stage.CONSTRUCTION,
        n.budget_gate,
        ("plan",),
        ("gate_rounds", "budget_decision"),
        m.BudgetDecisionModel,
    ),
    _step(
        Stage.CONSTRUCTION,
        n.apply_rewrite,
        ("plan", "budget_decision"),
        ("plan",),
        m.PlanRefModel,
    ),
    _step(
        Stage.EXECUTION,
        n.enqueue_async,
        ("plan", "budget_decision"),
        ("job", "submission_error"),
        m.JobTicketModel,
    ),
    _step(
        Stage.EXECUTION,
        n.execution,
        ("plan", "budget_decision"),
        ("final_result",),
        m.ResultPayload,
    ),
    _step(
        Stage.INTERPRETATION, n.clarification, ("plan", "options"), _OFFER, m.OptionSet
    ),
)
COMPONENTS: dict[str, Component] = {c.name: c for c in _ALL}


# ---------------------------------------------------------------------------
# Routing
# ---------------------------------------------------------------------------


def route_after_entities(s: m.NLInterfaceState) -> str:
    """A term with no counterpart is asked, if somebody is there to answer."""
    assert s.entity_result is not None
    return "ask" if s.entity_result.unresolved and not s.use_defaults else "resolved"


def route_after_time(s: m.NLInterfaceState) -> str:
    """A period without dates is asked, if somebody is there to answer."""
    return "ask" if n.missing_period(s) and not s.use_defaults else "stated"


def route_after_term(s: m.NLInterfaceState) -> str:
    if s.entity_result is None:  # the new text has not been read yet
        return "reresolve"
    return "give_up" if s.invalid_picks >= MAX_INVALID_PICKS else "invalid"


def route_after_confirmation(s: m.NLInterfaceState) -> str:
    if s.selected is not None:
        return "confirmed"
    if s.selection is not None:  # refine or more; an invalid answer leaves None
        return "revise"
    return "give_up" if s.invalid_picks >= MAX_INVALID_PICKS else "invalid"


def route_after_revision(s: m.NLInterfaceState) -> str:
    return "regenerate" if s.entity_result is not None else "reresolve"


def _delivery(s: m.NLInterfaceState) -> str:
    assert s.budget_decision is not None
    return "enqueue" if s.budget_decision.runs_as == "ASYNC" else "execute"


def route_budget(s: m.NLInterfaceState) -> str:
    assert s.budget_decision is not None
    special = {"REWRITE": "rewrite", "CLARIFY": "clarify", "REJECT": "explain"}
    return special.get(s.budget_decision.type.value) or _delivery(s)


def route_after_rewrite(s: m.NLInterfaceState) -> str:
    return _delivery(s)


#: Unconditional successors (``None`` ends the turn).
EDGES: dict[str, str | None] = {
    "compositional_detection": "candidate_generation",
    "candidate_generation": "candidate_ranking",
    "candidate_ranking": "confirmation_loop",
    "dag_construction": "budget_gate",
    "clarification": "confirmation_loop",
    "enqueue_async": "explanation_rendering",
    "execution": "explanation_rendering",
    "explanation_rendering": None,
}

#: Routed successors: the router and its label → node map.
BRANCHES: dict[str, tuple[Router, dict[str, str]]] = {
    "entity_resolution": (
        route_after_entities,
        {"resolved": "temporal_classification", "ask": "term_clarification"},
    ),
    "temporal_classification": (
        route_after_time,
        {"stated": "compositional_detection", "ask": "term_clarification"},
    ),
    "term_clarification": (
        route_after_term,
        {
            "reresolve": "entity_resolution",
            "invalid": "term_clarification",
            "give_up": "explanation_rendering",
        },
    ),
    "confirmation_loop": (
        route_after_confirmation,
        {
            "confirmed": "dag_construction",
            "revise": "apply_refinement",
            "invalid": "confirmation_loop",
            "give_up": "explanation_rendering",
        },
    ),
    "apply_refinement": (
        route_after_revision,
        {"reresolve": "entity_resolution", "regenerate": "candidate_generation"},
    ),
    "budget_gate": (
        route_budget,
        {
            "execute": "execution",
            "enqueue": "enqueue_async",
            "rewrite": "apply_rewrite",
            "clarify": "clarification",
            "explain": "explanation_rendering",
        },
    ),
    "apply_rewrite": (
        route_after_rewrite,
        {"execute": "execution", "enqueue": "enqueue_async"},
    ),
}
