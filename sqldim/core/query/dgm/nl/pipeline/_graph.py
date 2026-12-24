"""Assembly of the §11.10 graph from :mod:`._topology`.

Every node runs inside one boundary that

* requires a :class:`DGMRuntime` and the state fields the node needs;
* records a failure of the :data:`RECORDED` kinds as the typed ``error``, and
  lets every other exception leave the graph;
* refuses an update that writes an undeclared field or breaks a state
  invariant, and stores the rest as plain data.

A recorded ``error`` routes to ``explanation_rendering`` from any node.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable
from enum import Enum
from typing import Any

import logfire
from langgraph.config import get_config
from langgraph.graph import END, StateGraph
from langgraph.runtime import Runtime
from pydantic import BaseModel

from sqldim.core.query.dgm.nl.pipeline._agents import (
    AGENT_TIMEOUT_S,
    NLAgents,
    build_agents,
)
from sqldim.core.query.dgm.nl.pipeline._errors import RECORDED, turn_error
from sqldim.core.query.dgm.nl.pipeline._nodes import NodeContext
from sqldim.core.query.dgm.nl.pipeline._runtime import DGMRuntime
from sqldim.core.query.dgm.nl.pipeline._schemas import NLInterfaceState
from sqldim.core.query.dgm.nl.pipeline._topology import (
    BRANCHES,
    COMPONENTS,
    EDGES,
    ENTRY,
    FAILURE_NODE,
    Component,
    Router,
)
from sqldim.core.query.dgm.nl.pipeline._turns import check_thread
from sqldim.core.query.dgm.runtime import InvalidRuntimeArgument, NotConfigured

__all__ = ["build_nl_pipeline"]

_FAILED = "failed"


def _require(c: Component, s: NLInterfaceState, context: object) -> DGMRuntime:
    if not isinstance(context, DGMRuntime):
        raise NotConfigured(
            "pass the DGMRuntime as context= on every invocation and resume"
        )
    unset = [f for f in c.needs if getattr(s, f) is None]
    if unset:
        raise InvalidRuntimeArgument(f"{c.name} started without {', '.join(unset)}")
    return context


def _plain(value: Any) -> Any:
    """*value* without model or enum instances.

    A checkpoint holds only data, so reading one never depends on importing
    this package's classes; the models are rebuilt when the next node starts.
    """
    if isinstance(value, BaseModel):
        return {k: _plain(v) for k, v in value}
    if isinstance(value, Enum):
        return value.value
    if isinstance(value, dict):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_plain(v) for v in value]
    return value


def _checked(
    c: Component, s: NLInterfaceState, update: dict[str, Any]
) -> dict[str, Any]:
    undeclared = set(update) - {*c.writes, "error"}
    if undeclared:
        raise InvalidRuntimeArgument(f"{c.name} may not write {sorted(undeclared)}")
    NLInterfaceState.model_validate({**dict(s), **update})
    return {k: _plain(v) for k, v in update.items()}


def _failure(s: NLInterfaceState, exc: Exception, node: str) -> dict[str, Any]:
    """The first failure of a turn is the one reported."""
    if s.error is not None and node == FAILURE_NODE:
        return {}
    return {"error": turn_error(exc, node)}


def _boundary(c: Component, agents: NLAgents, timeout_s: float) -> Callable[..., Any]:
    async def node(
        state: NLInterfaceState, runtime: Runtime[DGMRuntime]
    ) -> dict[str, Any]:
        # LangGraph injects the context by this parameter's name, `runtime`.
        context = _require(c, state, runtime.context)
        key = check_thread(context, get_config()["configurable"].get("thread_id"))
        ctx = NodeContext(context, agents, timeout_s, runtime.stream_writer, key)
        with logfire.span("dgm.nl.{node}", node=c.name, stage=c.stage.value):
            try:
                update = await c.fn(state, ctx)
            except RECORDED as exc:
                update = _failure(state, exc, c.name)
            return _checked(c, state, update)

    node.__name__ = c.name
    return node


def _or_failed(route: Router) -> Router:
    def routed(state: NLInterfaceState) -> str:
        return _FAILED if state.error is not None else route(state)

    return routed


def _always(label: str) -> Router:
    return lambda _state: label


def _connect(graph: StateGraph[Any, Any, Any, Any], name: str) -> None:
    if name in BRANCHES:
        route, targets = BRANCHES[name]
    else:
        target = EDGES[name]
        if target is None:
            graph.add_edge(name, END)
            return
        route, targets = _always(target), {target: target}
    labels: dict[Hashable, str] = {_FAILED: FAILURE_NODE}
    labels.update(targets)
    graph.add_conditional_edges(name, _or_failed(route), labels)


def build_nl_pipeline(
    *, model: Any, checkpointer: Any, agent_timeout_s: float = AGENT_TIMEOUT_S
) -> Any:
    """Compile the fifteen-node graph; a missing component is an error here.

    *model* backs the five agents and *checkpointer* holds the state between
    a question and its answer; neither has a default.  Invoke with
    ``ainvoke({"utterance": ...}, config, context=DGMRuntime(...))`` and answer
    an interrupt with ``Command(resume=...)`` under the same config, passing
    the runtime again.  ``thread_config`` builds the config, ``turn_result``
    reads what ``ainvoke`` returns, and ``resume_turn`` continues a thread
    after a failure.
    """
    if checkpointer is None or isinstance(checkpointer, bool):
        raise NotConfigured("the NL pipeline needs a checkpointer for its interrupts")
    agents = build_agents(model)
    graph = StateGraph(NLInterfaceState, context_schema=DGMRuntime)
    for name, component in COMPONENTS.items():
        graph.add_node(name, _boundary(component, agents, agent_timeout_s))
    graph.set_entry_point(ENTRY)
    for name in COMPONENTS:
        _connect(graph, name)
    return graph.compile(checkpointer=checkpointer)
