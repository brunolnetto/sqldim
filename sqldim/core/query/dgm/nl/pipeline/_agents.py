"""The five specialist agents of §11.10.

Each takes :class:`DGMRuntime` as its dependency type and returns a typed
output.  What an agent names is checked against the runtime it was given:
an alias, property or key outside the declared schema is sent back to the
model, and after :data:`OUTPUT_RETRIES` attempts the node fails.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from typing import Any, TypeVar

from pydantic_ai import Agent, ModelRetry, RunContext
from pydantic_ai.exceptions import ModelAPIError

from sqldim.core.query.dgm.nl.pipeline._errors import AgentTimeout, AgentUnavailable
from sqldim.core.query.dgm.nl.pipeline._runtime import DGMRuntime
from sqldim.core.query.dgm.nl.pipeline._schemas import (
    CandidateRankingResult,
    CompositionalDetectionResult,
    EntityResolutionResult,
    ExplanationRenderResult,
    PropRefModel,
    TemporalClassificationResult,
)
from sqldim.core.query.dgm.runtime import (
    GroundedEntityRegistry,
    NotConfigured,
    UnknownIdentifier,
)

__all__ = ["AGENT_TIMEOUT_S", "OUTPUT_RETRIES", "NLAgents", "build_agents", "run_agent"]

AGENT_TIMEOUT_S: float = 30
OUTPUT_RETRIES = 2

Out = TypeVar("Out")
Ctx = RunContext[DGMRuntime]


@dataclass(frozen=True)
class NLAgents:
    """One agent per §11.2 task."""

    entity: Agent[DGMRuntime, EntityResolutionResult]
    temporal: Agent[DGMRuntime, TemporalClassificationResult]
    compositional: Agent[DGMRuntime, CompositionalDetectionResult]
    ranking: Agent[DGMRuntime, CandidateRankingResult]
    explanation: Agent[DGMRuntime, ExplanationRenderResult]


async def run_agent(
    agent: Agent[DGMRuntime, Out], prompt: str, runtime: DGMRuntime, timeout_s: float
) -> Out:
    """One awaited agent call; a timeout or an unreachable model fails the step."""
    try:
        result = await asyncio.wait_for(agent.run(prompt, deps=runtime), timeout_s)
    except TimeoutError as exc:
        raise AgentTimeout(f"no answer from the agent within {timeout_s}s") from exc
    except ModelAPIError as exc:
        raise AgentUnavailable(str(exc)) from exc
    return result.output


# ---------------------------------------------------------------------------
# Closed vocabulary (§11.8)
# ---------------------------------------------------------------------------


def _undeclared(reg: GroundedEntityRegistry, refs: list[PropRefModel]) -> list[str]:
    known = {
        p for t in set(reg.alias_types.values()) for p in reg.prop_refs(t)
    }  # alias.prop for every bound alias
    return [str(r) for r in refs if str(r) not in known]


def _declared_entities(ctx: Ctx, out: EntityResolutionResult) -> EntityResolutionResult:
    reg = ctx.deps.entity_registry
    unknown = _undeclared(reg, out.resolved)
    unknown += sorted(set(out.node_aliases.values()) - set(reg.alias_types))
    if unknown:
        raise ModelRetry(
            f"{unknown} are not declared; use only values the tools return and "
            "list the terms they stand for as unresolved"
        )
    return out


def _declared_key(
    ctx: Ctx, out: CompositionalDetectionResult
) -> CompositionalDetectionResult:
    refs = [] if out.join_key is None else [out.join_key]
    if _undeclared(ctx.deps.entity_registry, refs):
        raise ModelRetry(f"join_key {out.join_key} is not a declared property")
    return out


def _known_types(ctx: Ctx, exc: UnknownIdentifier) -> ModelRetry:
    return ModelRetry(f"{exc}; declared: {sorted(ctx.deps.schema.node_types)}")


def get_valid_prop_refs(ctx: Ctx, node_type: str) -> list[str]:
    """Every valid 'alias.prop' for the aliases bound to the given node type."""
    try:
        return ctx.deps.entity_registry.prop_refs(node_type)
    except UnknownIdentifier as exc:
        raise _known_types(ctx, exc) from exc


def get_verb_labels(ctx: Ctx, from_type: str, to_type: str) -> list[str]:
    """Verb labels of the edges declared from one node type to another."""
    try:
        return list(ctx.deps.entity_registry.verb_labels[(from_type, to_type)])
    except UnknownIdentifier as exc:
        raise _known_types(ctx, exc) from exc


# ---------------------------------------------------------------------------
# Construction
# ---------------------------------------------------------------------------

_ENTITY = (
    "Map natural language terms to DGM PropRef values. "
    "Use get_valid_prop_refs to check what exists. "
    "Only return PropRef values the tool confirms. "
    "Mark anything not found as unresolved — do not guess."
)
_TEMPORAL = (
    "Classify temporal intent. Map to exactly one of: mode, property_ or "
    "window_type. If there is no temporal intent, leave all of them null with "
    "confidence 0."
)
_COMPOSITIONAL = (
    "Detect multi-question composition. UNION='or'; INTERSECT='and both'; "
    "JOIN='compared to/alongside' (give its join_key); CHAIN='then/among those'. "
    "Leave operation null for atomic questions."
)
_RANKING = (
    "Order the provided candidate ids by linguistic proximity to the utterance. "
    "Return every id exactly once. Do not add or remove ids. "
    "Assign one confidence score in [0,1] per id."
)
_EXPLANATION = (
    "Render the supplied facts about a query as natural language (2-4 sentences). "
    "State only what the supplied facts say: do not claim that a job was queued "
    "unless a job ticket is present, or that a result exists unless one is "
    "supplied. Repeat every warning. If there is an error, say what failed; if "
    "terms are unresolved, ask the user what they mean."
)


def _agent(model: Any, output: type[Out], text: str) -> Agent[DGMRuntime, Out]:
    return Agent(
        model,
        deps_type=DGMRuntime,
        output_type=output,
        instructions=text,
        output_retries=OUTPUT_RETRIES,
    )


def build_agents(model: Any) -> NLAgents:
    """The five agents on *model*; there is no default model (D42)."""
    if model is None:
        raise NotConfigured("the NL pipeline needs a model for its five agents")
    entity = _agent(model, EntityResolutionResult, _ENTITY)
    entity.tool(get_valid_prop_refs)
    entity.tool(get_verb_labels)
    entity.output_validator(_declared_entities)
    compositional = _agent(model, CompositionalDetectionResult, _COMPOSITIONAL)
    compositional.output_validator(_declared_key)
    return NLAgents(
        entity=entity,
        temporal=_agent(model, TemporalClassificationResult, _TEMPORAL),
        compositional=compositional,
        ranking=_agent(model, CandidateRankingResult, _RANKING),
        explanation=_agent(model, ExplanationRenderResult, _EXPLANATION),
    )
