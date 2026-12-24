"""The implemented topology is the one §11.10 documents (#221).

The python blocks of §11.10 are executed as written: the graph they assemble
is compared with the implementation's, and one documented turn is run through
it with test models and a stand-in runtime.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path
from types import ModuleType, SimpleNamespace
from typing import Any

import pytest
from langgraph.checkpoint.memory import InMemorySaver
from langgraph.graph import END
from langgraph.types import Command
from pydantic_ai.models.test import TestModel as FixedModel

from sqldim.core.query.dgm.runtime import Listing
from sqldim.core.query.dgm.nl.pipeline import (
    BRANCHES,
    COMPONENTS,
    EDGES,
    NLInterfaceState,
    build_nl_pipeline,
)
from sqldim.core.query.dgm.nl.pipeline._topology import ENTRY, FAILURE_NODE
from tests.query._nl_pipeline_fixtures import Script

SPEC = Path(__file__).parents[2] / "docs/motivation/dimensional_graph_modelling.md"

Edges = set[tuple[str, str]]


@pytest.fixture
def documented(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """The namespace left by executing the §11.10 blocks in order."""
    monkeypatch.setenv("ANTHROPIC_API_KEY", "unused: every model is overridden")
    text = SPEC.read_text(encoding="utf-8")
    section = text[text.index("### 11.10") : text.index("## 12  Supervisor")]
    module = ModuleType("spec_11_10")  # annotations are resolved through it
    monkeypatch.setitem(sys.modules, module.__name__, module)
    for i, block in enumerate(re.findall(r"```python\n(.*?)```", section, re.S)):
        exec(compile(block, f"§11.10 block {i}", "exec"), vars(module))
    return vars(module)


def _edges(graph: Any) -> Edges:
    routed = {
        (source, target)
        for source, branches in graph.branches.items()
        for branch in branches.values()
        for target in branch.ends.values()
    }
    return set(graph.edges) | routed


def _implemented() -> Edges:
    return _edges(
        build_nl_pipeline(model=Script().model, checkpointer=InMemorySaver()).builder
    )


class TestAgainstTheSpecification:
    def test_same_fifteen_nodes(self, documented: dict[str, Any]) -> None:
        assert set(COMPONENTS) == set(documented["graph"].nodes)
        kinds = [c.kind for c in COMPONENTS.values()]
        assert (kinds.count("agent"), kinds.count("deterministic")) == (5, 10)

    def test_same_edges_plus_the_failure_edges(
        self, documented: dict[str, Any]
    ) -> None:
        spec = _edges(documented["graph"])
        failure = {(n, FAILURE_NODE) for n in COMPONENTS if n != FAILURE_NODE}
        assert _implemented() == spec | failure

    def test_state_has_every_documented_field(self, documented: dict[str, Any]) -> None:
        spec = set(documented["NLInterfaceState"].model_fields)
        ours = set(NLInterfaceState.model_fields)
        assert spec <= ours and ours - spec == {"follow_up_suggestions"}

    @pytest.mark.parametrize(
        ("spec_name", "agent"),
        [
            ("EntityResolutionResult", "entity_resolution"),
            ("TemporalClassificationResult", "temporal_classification"),
            ("CompositionalDetectionResult", "compositional_detection"),
            ("CandidateRankingResult", "candidate_ranking"),
            ("ExplanationRenderResult", "explanation_rendering"),
        ],
    )
    def test_agent_outputs_have_the_documented_fields(
        self, documented: dict[str, Any], spec_name: str, agent: str
    ) -> None:
        schema = COMPONENTS[agent].schema
        assert schema.__name__ == spec_name
        assert set(schema.model_fields) == set(documented[spec_name].model_fields)

    async def test_the_documented_graph_runs(self, documented: dict[str, Any]) -> None:
        ns = SimpleNamespace(**documented)
        candidate = ns.QueryCandidate(
            candidate_id="c_1",
            spec={},
            description="d",
            band_coverage=[],
            cost_estimate=1,
        )
        runtime = ns.DGMRuntime(
            schema=None,
            entity_registry=None,
            query_dag=SimpleNamespace(
                make_from_spec=lambda spec: 0,
                schema_version="g1",
                question_key=lambda node: "q",
                plan_for=lambda ref: "plan",
                decompose_by_key=lambda key: {},
            ),
            recommender=SimpleNamespace(
                top_k_candidates=lambda **kw: Listing([candidate])
            ),
            gate=lambda plan, budget: SimpleNamespace(type="PROCEED"),
            executor=SimpleNamespace(
                run=lambda plan, mode: {"rows": [1], "mode": mode}
            ),
            budget=None,
        )
        config = {"configurable": {"thread_id": "t"}}
        agents = ("entity", "temporal", "compositional", "ranking", "explanation")
        for name in agents:
            getattr(ns, f"{name}_agent").model = FixedModel(call_tools=[])
        asked = await ns.nl_app.ainvoke(
            {"utterance": "x"}, config=config, context=runtime
        )
        shown = asked["__interrupt__"][0].value
        assert shown["type"] == "term"  # the fixed model leaves one unresolved
        read = {n: [] for n in ("resolved", "values", "unresolved")}
        read |= {"node_aliases": {}, "utterance_version": 1}
        ns.entity_agent.model = FixedModel(call_tools=[], custom_output_args=read)
        asked = await ns.nl_app.ainvoke(
            Command(resume={"action": "explain", "text": "y"}),
            config=config,
            context=runtime,
        )
        shown = asked["__interrupt__"][0].value
        assert shown["type"] == "candidates"
        answer = {
            "action": "select",
            "option_set_version": shown["option_set_version"],
            "candidate_id": "c_1",
        }
        done = await ns.nl_app.ainvoke(
            Command(resume=answer), config=config, context=runtime
        )
        assert done["final_result"] == {"rows": [1], "mode": "PROCEED"}


class TestTables:
    def test_every_component_has_exactly_one_way_out(self) -> None:
        assert set(EDGES) | set(BRANCHES) == set(COMPONENTS)
        assert not set(EDGES) & set(BRANCHES)

    def test_every_node_is_reachable_and_the_turn_ends(self) -> None:
        edges = _implemented()
        seen, todo = set(), [ENTRY]
        while todo:
            node = todo.pop()
            if node not in seen:
                seen.add(node)
                todo += [t for s, t in edges if s == node]
        assert seen == {*COMPONENTS, END}
        assert {s for s, t in edges if t == END} == {FAILURE_NODE}

    def test_rewrite_never_returns_to_the_gate(self) -> None:
        after = {t for s, t in _implemented() if s == "apply_rewrite"}
        assert after == {"execution", "enqueue_async", FAILURE_NODE}

    def test_contracts_name_state_fields(self) -> None:
        fields = set(NLInterfaceState.model_fields)
        for c in COMPONENTS.values():
            assert {*c.needs, *c.writes} <= fields, c.name
        written = {f for c in COMPONENTS.values() for f in c.writes}
        assert written | {"error", "use_defaults"} == fields  # one is the caller's
