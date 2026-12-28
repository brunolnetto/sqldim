"""Schemas and node boundaries of the §11.10 pipeline (#222)."""

from __future__ import annotations

from dataclasses import replace
from datetime import timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from langchain_core.runnables.config import var_child_runnable_config
from pydantic import ValidationError
from pydantic_ai.messages import ModelResponse, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sqldim.core.query.dgm.model import DGMModel, NodeKind, NodeType, PropType
from sqldim.core.query.dgm.nl.pipeline import _schemas as m
from sqldim.core.query.dgm.nl.pipeline._agents import _misnamed, build_agents, run_agent
from sqldim.core.query.dgm.nl.pipeline._graph import _boundary
from sqldim.core.query.dgm.nl.pipeline._topology import COMPONENTS
from sqldim.core.query.dgm.planner._gate import (
    AsyncDecision,
    PaginateDecision,
    ProceedDecision,
    RejectDecision,
    RewriteDecision,
    SampleDecision,
    SampleMethod,
    StreamDecision,
    Substitution,
)
from sqldim.core.query.dgm.nl.pipeline import thread_config
from sqldim.core.query.dgm.runtime import (
    GroundedEntityRegistry,
    InvalidRuntimeArgument,
    SchemaVocabulary,
)
from tests.query._nl_pipeline_fixtures import SINK, schema, world
from tests.query._runtime_fixtures import plan_of, q_eu

CANDIDATE = {
    "candidate_id": "a",
    "spec": {},
    "description": "d",
    "band_coverage": ["B1"],
    "cost_estimate": 1.0,
}
OPTIONS = {
    "version": 1,
    "kind": "candidates",
    "items": [CANDIDATE],
    "schema_version": "g1",
}
ASYNC = AsyncDecision(sink=SINK, callback="cb", ttl=timedelta(hours=1))
GATE_ASYNC = {"type": "ASYNC", "sink": "S", "callback": "cb", "ttl_s": 1}
RESULT = {"mode": "PROCEED", "columns": [], "rows": []}


@pytest.mark.parametrize(
    ("model", "data"),
    [
        (m.TemporalClassificationResult, {"confidence": 1.1}),
        (m.TemporalClassificationResult, {"confidence": 1, "window_type": "WEEKLY"}),
        (m.TemporalClassificationResult, {"confidence": 1, "mode": "SAFETY"}),
        (
            m.TemporalClassificationResult,
            {"confidence": 1, "mode": "NEXT", "window_type": "YTD"},
        ),
        (m.CompositionalDetectionResult, {"confidence": 1, "operation": "JOIN"}),
        (m.CompositionalDetectionResult, {"confidence": 1, "operation": "EXCEPT"}),
        (
            m.CompositionalDetectionResult,
            {
                "confidence": 1,
                "operation": "UNION",
                "join_key": {"alias": "c", "prop": "id"},
            },
        ),
        (m.CandidateRankingResult, {"order": ["a"], "confidence": []}),
        (
            m.ExplanationRenderResult,
            {"explanation": " \n", "follow_up_suggestions": []},
        ),
        (m.EntityResolutionResult, {"resolved": []}),
        (m.OptionSet, {**OPTIONS, "items": []}),
        (m.OptionSet, {**OPTIONS, "items": [CANDIDATE, CANDIDATE]}),
        (m.OptionSet, {**OPTIONS, "schema_version": ""}),
        (m.QueryCandidate, {**CANDIDATE, "dag_node_id": 1}),
        (m.Selection, {"action": "select", "candidate_id": "a"}),
        (m.Selection, {"action": "refine"}),
        (m.PlanRefModel, {"question_key": "q", "plan_version": 1}),
        (
            m.PlanRefModel,
            {"question_key": "q", "plan_version": 2, "applied_rewrites": ["R", "R"]},
        ),
        (m.BudgetDecisionModel, {"type": "REWRITE", "delivery": "PROCEED"}),
        (m.BudgetDecisionModel, {"type": "SAMPLE"}),
        (m.BudgetDecisionModel, {"type": "SAMPLE", "delivery": "ASYNC"}),
        (m.BudgetDecisionModel, {"type": "ASYNC", "sink": "S"}),
        (m.BudgetDecisionModel, {"type": "PAGINATE"}),
        (m.BudgetDecisionModel, {"type": "REJECT"}),
        (m.BudgetDecisionModel, {"type": "PROCEED", "delivery": "STREAM"}),
        (m.JobTicketModel, {"job_id": "", "status": "QUEUED"}),
        (m.NLInterfaceState, {"utterance": "  "}),
        (m.NLInterfaceState, {"utterance": "x", "unknown": 1}),
        (m.NLInterfaceState, {"utterance": "x", "final_result": RESULT}),
        (
            m.NLInterfaceState,
            {
                "utterance": "x",
                "budget_decision": {"type": "PROCEED"},
                "job": {"job_id": "j", "status": "QUEUED"},
            },
        ),
        (
            m.NLInterfaceState,
            {
                "utterance": "x",
                "budget_decision": GATE_ASYNC,
                "job": {"job_id": "j", "status": "QUEUED"},
                "submission_error": "no",
            },
        ),
        (
            m.NLInterfaceState,
            {"utterance": "x", "budget_decision": GATE_ASYNC, "final_result": RESULT},
        ),
    ],
)
def test_invalid_data_is_refused(model: Any, data: dict[str, Any]) -> None:
    with pytest.raises(ValidationError):
        model.model_validate(data)


def test_the_refused_option_sets_differ_from_a_valid_one() -> None:
    assert m.OptionSet.model_validate(OPTIONS).get("a") is not None


def test_the_model_is_not_asked_for_the_utterance_version() -> None:
    for name in ("entity_resolution", "temporal_classification"):
        output = COMPONENTS[name].schema
        assert "utterance_version" in output.model_fields
        assert "utterance_version" not in output.model_json_schema()["properties"]


@pytest.mark.parametrize(
    ("decision", "runs_as", "carries"),
    [
        (ProceedDecision(), "PROCEED", {}),
        (StreamDecision(), "STREAM", {}),
        (PaginateDecision(page_size=7), "PAGINATE", {"page_size": 7}),
        (ASYNC, "ASYNC", {"sink": SINK.value, "callback": "cb", "ttl_s": 3600}),
        (RejectDecision(reason="r"), "REJECT", {"reason": "r"}),
        (
            RewriteDecision(
                plan=plan_of(q_eu()),
                substitution=Substitution.CONE_SCOPE,
                warning="w",
                then=ASYNC,
            ),
            "ASYNC",
            {"rewrite_rule": "CONE_SCOPE", "warning": "w", "ttl_s": 3600},
        ),
        (
            SampleDecision(
                plan=plan_of(q_eu()),
                fraction=0.1,
                method=SampleMethod.RANDOM,
                error_bound=0.05,
                confidence=0.95,
                then=PaginateDecision(page_size=3),
            ),
            "PAGINATE",
            {"page_size": 3},
        ),
    ],
)
def test_every_gate_decision_is_carried(
    decision: Any, runs_as: str, carries: dict[str, Any]
) -> None:
    d = m.BudgetDecisionModel.of(decision)
    assert (d.type, d.runs_as) == (decision.kind, runs_as)
    assert {k: getattr(d, k) for k in carries} == carries


# ---------------------------------------------------------------------------
# Boundary
# ---------------------------------------------------------------------------


async def _enter(component: Any, **state: Any) -> dict[str, Any]:
    node = _boundary(component, agents=None, timeout_s=1)  # type: ignore[arg-type]
    context = world().runtime
    runtime = SimpleNamespace(context=context, stream_writer=lambda _: None)
    # The graph sets the config of a running step here.
    token = var_child_runnable_config.set(thread_config(context, "t"))  # type: ignore[arg-type]
    try:
        return await node(m.NLInterfaceState(utterance="x", **state), runtime)
    finally:
        var_child_runnable_config.reset(token)


@pytest.mark.parametrize("name", [n for n, c in COMPONENTS.items() if c.needs[0] != "utterance"])  # fmt: skip
async def test_a_node_refuses_an_incomplete_state(name: str) -> None:
    with pytest.raises(InvalidRuntimeArgument, match=f"{name} started without"):
        await _enter(COMPONENTS[name])


def _returning(update: dict[str, Any]) -> Any:
    async def dag_construction(s: Any, c: Any) -> dict[str, Any]:
        return update

    return replace(COMPONENTS["dag_construction"], fn=dag_construction, needs=())


async def test_a_node_writes_only_its_declared_fields() -> None:
    with pytest.raises(InvalidRuntimeArgument, match="may not write"):
        await _enter(_returning({"final_result": RESULT}))


async def test_an_invalid_update_does_not_reach_the_state() -> None:
    with pytest.raises(ValidationError):
        await _enter(_returning({"plan": {"question_key": ""}}))


async def test_a_programming_error_is_not_recorded_as_a_turn_failure() -> None:
    async def dag_construction(s: Any, c: Any) -> dict[str, Any]:
        raise KeyError("bug")

    component = replace(COMPONENTS["dag_construction"], fn=dag_construction, needs=())
    with pytest.raises(KeyError):
        await _enter(component)


async def test_results_of_another_utterance_are_refused() -> None:
    """Agreeing with each other is not enough: they must match the state."""
    old = {"utterance_version": 1}
    update = await _enter(
        COMPONENTS["candidate_generation"],
        utterance_version=2,
        entity_result={
            "resolved": [],
            "values": [],
            "unresolved": [],
            "node_aliases": {},
            **old,
        },
        temporal_result={"confidence": 0, **old},
        compositional={"confidence": 0, **old},
    )
    assert update["error"]["code"] == "INVALID"


# ---------------------------------------------------------------------------
# Grounding tools and runtime (§11.3, §11.8)
# ---------------------------------------------------------------------------


async def _call_tool(tool: str, args: dict[str, Any]) -> Any:
    """What the entity agent's model reads back after calling *tool*."""
    seen: list[Any] = []

    async def model(messages: list[Any], info: AgentInfo) -> ModelResponse:
        if len(messages) == 1:
            return ModelResponse(parts=[ToolCallPart(tool, args)])
        seen.append(messages[-1].parts[0].content)
        answer = {"resolved": [], "values": [], "unresolved": [], "node_aliases": {}}
        return ModelResponse(parts=[ToolCallPart(info.output_tools[0].name, answer)])

    agent = build_agents(FunctionModel(model)).entity
    await run_agent(agent, "x", world().runtime, 5)
    return seen[0]


@pytest.mark.parametrize(
    ("tool", "args", "answer"),
    [
        ("get_valid_prop_refs", {"node_type": "Customer"}, ["c.id", "c.region"]),
        ("get_verb_labels", {"from_type": "Customer", "to_type": "Sale"}, ["placed"]),
        ("get_verb_labels", {"from_type": "Sale", "to_type": "Customer"}, []),
        ("get_valid_prop_refs", {"node_type": "c"}, ["c.id", "c.region"]),
        ("get_verb_labels", {"from_type": "c", "to_type": "s"}, ["placed"]),
        ("get_value_type", {"alias": "s", "prop": "revenue"}, "Real"),
    ],
)
async def test_tools_read_the_declared_schema(
    tool: str, args: dict[str, Any], answer: list[str]
) -> None:
    assert await _call_tool(tool, args) == answer


@pytest.mark.parametrize(
    ("tool", "args"),
    [
        ("get_valid_prop_refs", {"node_type": "Supplier"}),
        ("get_verb_labels", {"from_type": "Customer", "to_type": "Supplier"}),
    ],
)
async def test_an_unknown_type_is_told_apart_from_no_match(
    tool: str, args: dict[str, Any]
) -> None:
    reply = await _call_tool(tool, args)
    assert "'Supplier' is not declared" in reply and "['Customer', 'Sale']" in reply


async def test_the_type_of_an_undeclared_property_is_refused() -> None:
    reply = await _call_tool("get_value_type", {"alias": "c", "prop": "salary"})
    assert "c.salary is not a declared property" in reply


async def _entity_run(utterance: str, *answers: dict[str, Any]) -> tuple[Any, Any]:
    """The result of the entity agent, and what its model is told before each of
    its *answers*."""
    told: list[Any] = []

    async def model(messages: list[Any], info: AgentInfo) -> ModelResponse:
        told.append((messages[-1].parts[-1].content, info))
        empty = {"resolved": [], "values": [], "unresolved": [], "node_aliases": {}}
        answer = empty | answers[len(told) - 1]
        return ModelResponse(parts=[ToolCallPart(info.output_tools[0].name, answer)])

    out = await run_agent(
        build_agents(FunctionModel(model)).entity, utterance, world().runtime, 5
    )
    return out, told


async def _entity_turns(utterance: str, *answers: dict[str, Any]) -> list[Any]:
    return (await _entity_run(utterance, *answers))[1]


GOOD = {
    "node_aliases": {"customers": "c"},
    "prop_terms": {"turnover": "s.revenue"},
    "resolved": [{"alias": "s", "prop": "revenue"}],
    "functions": [{"fn": "SUM", "alias": "s", "prop": "revenue", "words": "total"}],
    "relations": [{"labels": ["placed"], "words": "placed"}],
}
SAID = "total turnover that customers placed"


async def test_the_model_is_told_what_each_field_of_the_entities_holds() -> None:
    [(_, info)] = await _entity_turns(SAID, GOOD)
    schema = info.output_tools[0].parameters_json_schema
    fields = schema["properties"]
    assert all(
        "description" in f for n, f in fields.items() if n != "utterance_version"
    )
    assert "words are the key" in fields["prop_terms"]["description"]
    assert "words are the key" in fields["node_aliases"]["description"]
    labels = schema["$defs"]["RelationMention"]["properties"]["labels"]
    assert "label alone" in labels["description"]
    assert "placed (Customer to Sale)" in (info.instructions or "")


async def test_a_map_the_wrong_way_round_is_explained() -> None:
    turned = GOOD | {
        "node_aliases": {"c": "customers"},
        "prop_terms": {"s.revenue": "total turnover"},
        "functions": [],
    }
    _, (retry, _) = await _entity_turns(SAID, turned, GOOD)
    assert "write {'customers': 'c'}" in retry
    assert "write {'total turnover': 's.revenue'}" in retry
    # the words are there, so they are neither undeclared nor left out
    assert "not declared" not in retry and "was not used" not in retry


async def test_every_problem_of_an_output_is_sent_back_at_once() -> None:
    wrong = GOOD | {
        "prop_terms": {"s.revenue": "turnover", "margin": "s.margin"},
        "functions": [GOOD["functions"][0] | {"words": "sum"}],  # type: ignore[index]
        "relations": [{"labels": ["Customer placed Sale"], "words": "placed"}],
        "values": [
            {
                "ref": {"alias": "c", "prop": "region"},
                "op": "=",
                "words": "North",
                "value": "North",
            }
        ],
    }
    _, (retry, _) = await _entity_turns(SAID, wrong, GOOD)
    for part in (
        "write {'turnover': 's.revenue'}",
        "['s.margin'] are not declared",
        "'sum' does not occur",
        "Customer placed Sale is not a declared relation",
        "give the label alone",
        "c.region: ",
    ):
        assert part in retry, part


async def test_a_refused_value_keeps_its_comparison_or_is_given_up() -> None:
    limit = {"ref": {"alias": "s", "prop": "revenue"}, "op": "<=", "value": 2}
    wrong = {"values": [limit | {"words": "two"}]}
    _, (retry, _) = await _entity_turns("sales up to two", wrong, {})
    assert "'two' is not a number written in digits" in retry
    assert "keep the comparison that they state. If that is not accepted" in retry
    assert not any(sign in retry for sign in "<>=")


async def test_a_comparison_that_the_words_do_not_state_is_sent_back() -> None:
    limit = {"ref": {"alias": "s", "prop": "revenue"}, "words": "2", "value": 2}
    wrong, right = ({"values": [limit | {"op": op}]} for op in ("<", "<="))
    _, (retry, _) = await _entity_turns("sales up to 2", wrong, right)
    assert "s.revenue: the words beside '2' do not state <" in retry
    assert "<=" not in retry


async def test_a_term_given_up_without_a_lookup_goes_back_once() -> None:
    lost = {"unresolved": ["turnover"]}
    _, (retry, _) = await _entity_turns(SAID, lost, GOOD)
    assert "no property was looked up for ['turnover']" in retry
    assert "get_valid_prop_refs" in retry
    # the model insists: the term is asked to the user, and the turn does not fail
    assert len(await _entity_turns(SAID, lost, lost)) == 2


async def test_a_term_that_is_used_and_unresolved_goes_back_once() -> None:
    """#340: the agent says whether the word computes or ranks."""
    both = GOOD | {"unresolved": ["total"]}
    _, (retry, _) = await _entity_turns(SAID, both, GOOD)
    assert "['total'] are used in functions and listed as unresolved" in retry
    # the model insists: the term is asked to the user, and the turn does not fail
    assert len(await _entity_turns(SAID, both, both)) == 2


@pytest.mark.parametrize(
    ("said", "sent_back", "asked"),
    [
        ("which region placed the highest turnover", 0, ["highest"]),
        ("the highest turnover placed by region", 1, []),
    ],
)
async def test_a_word_that_may_rank_is_asked(
    said: str, sent_back: int, asked: list[str]
) -> None:
    """The region with the highest turnover is not the highest of each region."""
    top = {"fn": "MAX", "alias": "s", "prop": "revenue", "words": "highest"}
    region = {"alias": "c", "prop": "region"}
    sure = GOOD | {"functions": [top], "node_aliases": {}}
    sure |= {"resolved": [region, *GOOD["resolved"]]}
    unsure = sure | {"unresolved": ["highest"]}
    assert (await _entity_run(said, sure))[0].unresolved == asked
    _, told = await _entity_run(said, unsure, unsure, unsure)
    assert sum("are used in functions" in t for t, _ in told) == sent_back


async def test_the_highest_of_all_needs_no_group() -> None:
    top = {"fn": "MAX", "alias": "s", "prop": "revenue", "words": "highest"}
    out, _ = await _entity_run("highest turnover placed", GOOD | {"functions": [top]})
    assert out.unresolved == []


async def test_a_term_unresolved_after_a_lookup_is_accepted() -> None:
    seen = []

    async def model(messages: list[Any], info: AgentInfo) -> ModelResponse:
        seen.append(messages[-1].parts[-1].part_kind)
        if len(messages) == 1:
            look = ToolCallPart("get_valid_prop_refs", {"node_type": "s"})
            return ModelResponse(parts=[look])
        answer = {"resolved": [], "values": [], "unresolved": ["margin"]}
        name = info.output_tools[0].name
        return ModelResponse(parts=[ToolCallPart(name, answer | {"node_aliases": {}})])

    agent = build_agents(FunctionModel(model)).entity
    out = await run_agent(agent, "the margin", world().runtime, 5)
    assert out.unresolved == ["margin"]
    assert seen == ["user-prompt", "tool-return"]


async def test_a_lookup_that_was_refused_is_no_lookup() -> None:
    seen: list[str] = []

    async def model(messages: list[Any], info: AgentInfo) -> ModelResponse:
        seen.append(str(messages[-1].parts[-1].content))
        if len(messages) == 1:
            look = ToolCallPart("get_valid_prop_refs", {"node_type": "Margin"})
            return ModelResponse(parts=[look])
        answer = {"resolved": [], "values": [], "unresolved": ["margin"]}
        name = info.output_tools[0].name
        return ModelResponse(parts=[ToolCallPart(name, answer | {"node_aliases": {}})])

    agent = build_agents(FunctionModel(model)).entity
    await run_agent(agent, "the margin", world().runtime, 5)
    assert len(seen) == 3 and "no property was looked up" in seen[-1]


async def test_a_term_that_stands_for_itself_and_is_asked_is_accepted() -> None:
    """#339: the entry says nothing that ``unresolved`` does not say."""
    lost = GOOD | {
        "unresolved": ["Churn risk"],
        "prop_terms": {"churn risk": "churn  risk", "turnover": "s.revenue"},
        "node_aliases": {"customers": "c", "churn risk": "churn risk"},
    }
    out, told = await _entity_run(SAID + " by churn risk", lost, lost)
    assert "stand for themselves" not in str(told[1][0])
    assert out.unresolved == ["Churn risk"]
    assert out.prop_terms == {"turnover": "s.revenue"}
    assert out.node_aliases == {"customers": "c"}


async def test_an_alias_that_the_user_wrote_is_a_reference() -> None:
    _, told = await _entity_run(SAID + " of c", GOOD | {"node_aliases": {"c": "c"}})
    assert len(told) == 1


@pytest.mark.parametrize(
    ("entry", "unresolved", "told"),
    [
        ({"brand": "brand"}, [], "['brand'] stand for themselves"),
        ({"churn risk": "c.churn"}, ["churn risk"], "['c.churn'] are not declared"),
    ],
)
async def test_a_term_is_never_taken_for_a_reference(
    entry: dict[str, str], unresolved: list[str], told: str
) -> None:
    wrong = GOOD | {"prop_terms": entry, "unresolved": unresolved}
    _, (retry, *_) = await _entity_turns(SAID, wrong, GOOD)
    assert told in retry


async def test_a_term_in_the_wrong_map_is_moved_not_called_undeclared() -> None:
    wrong = GOOD | {
        "node_aliases": {"turnover": "s.revenue"},
        "prop_terms": {"customers": "c"},
    }
    _, (retry, _) = await _entity_turns(SAID, wrong, GOOD)
    assert "{'customers': 'c'} are kinds of records: move them to node_a" in retry
    assert "{'turnover': 's.revenue'} are properties: move them to prop_t" in retry
    assert "not declared" not in retry


async def test_a_map_of_unknown_words_is_not_called_reversed() -> None:
    wrong = GOOD | {"prop_terms": {"turnover": "s.turnover"}}
    _, (retry, _) = await _entity_turns(SAID, wrong, GOOD)
    assert "['s.turnover'] are not declared" in retry
    assert "as unresolved, and in no other field" in retry
    assert "wrong way round" not in retry


async def test_an_invented_name_is_refused_with_the_declared_ones() -> None:
    """The agent can choose again, and need not give the term up (#347)."""
    wrong = GOOD | {"prop_terms": {"turnover": "c.revenue"}}
    _, (retry, _) = await _entity_turns(SAID, wrong, GOOD)
    reg = world().runtime.entity_registry
    own = sorted(reg.prop_refs("Customer"))
    assert "['c.revenue'] are not declared: the declared properties of" in retry
    assert f"these records are {own}; of that name there is" in retry
    assert "of that name there is ['s.revenue']" in retry
    assert "the aliases are" not in retry


async def test_a_property_without_its_record_is_told_where_it_is() -> None:
    wrong = GOOD | {"prop_terms": {"turnover": "revenue"}}
    _, (retry, _) = await _entity_turns(SAID, wrong, GOOD)
    assert "['revenue'] are not declared: of that name there is ['s.revenue']" in retry
    assert "the aliases are" not in retry


async def test_a_term_with_none_of_the_listed_names_is_left_unresolved() -> None:
    """The list is a look-up, and an entry that maps the term to nothing is dropped."""
    text = "churn risk of customers"
    invented = {
        "node_aliases": {"customers": "c"},
        "prop_terms": {"churn risk": "c.churn"},
    }
    given_up = invented | {
        "prop_terms": {"churn risk": ""},
        "unresolved": ["churn risk"],
    }
    out, told = await _entity_run(text, invented, given_up)
    assert len(told) == 2
    assert (out.unresolved, out.prop_terms) == (["churn risk"], {})


async def test_an_invented_alias_is_refused_with_the_declared_ones() -> None:
    wrong = GOOD | {"node_aliases": {"customers": "client"}}
    _, (retry, _) = await _entity_turns(SAID, wrong, GOOD)
    aliases = sorted(world().runtime.entity_registry.alias_types)
    assert f"['client'] are not declared: the aliases are {aliases}" in retry


async def test_an_entry_that_the_right_map_has_too_is_left_out() -> None:
    """#374: the agent has nothing to move, and would use up its retries."""
    props, nodes = GOOD["prop_terms"], GOOD["node_aliases"]
    twice = GOOD | {
        "node_aliases": nodes | props,  # type: ignore[operator]
        "prop_terms": props | nodes,  # type: ignore[operator]
    }
    out, told = await _entity_run(SAID, twice)
    assert len(told) == 1, "it is not sent back"
    assert (out.prop_terms, out.node_aliases) == (props, nodes)


@pytest.mark.parametrize("elsewhere", [{}, {"turnover": "c.region"}])
async def test_an_entry_of_the_wrong_map_alone_is_sent_back(
    elsewhere: dict[str, str],
) -> None:
    """Not in the right map, or with another reference there."""
    props = GOOD["prop_terms"]
    wrong = GOOD | {
        "node_aliases": GOOD["node_aliases"] | props,  # type: ignore[operator]
        "prop_terms": elsewhere,
    }
    _, told = await _entity_run(SAID, wrong, GOOD)
    assert "move them to prop_terms" in str(told[1][0])


def _read_as(prop: str, *more: str, words: str = "region") -> dict[str, Any]:
    keys = [{"alias": r[0], "prop": r[2:]} for r in (prop, *more)]
    return GOOD | {
        "prop_terms": {"turnover": "s.revenue", words: prop},
        "resolved": keys,
        "relations": [],
    }


async def test_the_name_of_a_property_read_as_another_is_sent_back_once() -> None:
    """#373: "brand" was read as the name of a supplier."""
    said, wrong = "total turnover by region", _read_as("c.id")
    out, told = await _entity_run(said, wrong, _read_as("c.region"))
    assert "'region' is the name of ['c.region'], not of c.id" in str(told[1][0])
    assert out.prop_terms["region"] == "c.region" and out.unresolved == []
    insists, told = await _entity_run(said, wrong, wrong)
    assert len(told) == 2 and insists.unresolved == ["region"], "the user is asked"


@pytest.mark.parametrize(
    ("words", "prop"),
    [
        ("regions", "c.region"),  # its own name, in the plural
        ("area", "c.region"),  # no property has this name
        ("customer", "c.id"),  # nor this one
    ],
)
async def test_other_words_for_a_property_are_the_agents_to_read(
    words: str, prop: str
) -> None:
    said = f"total turnover by {words}"
    out, told = await _entity_run(said, _read_as(prop, words=words))
    assert len(told) == 1 and out.unresolved == []


def test_a_name_that_is_the_records_own_is_not_misread() -> None:
    """With a type Region and a property Sale.region, both readings are right."""
    types = (
        NodeType("Region", NodeKind.DIM, {"title": PropType("String")}),
        NodeType("Sale", NodeKind.FACT, {"region": PropType("String")}),
        NodeType("Shop", NodeKind.DIM, {"title": PropType("String")}),
    )
    named = {"r": "Region", "s": "Sale", "h": "Shop"}
    reg = GroundedEntityRegistry(SchemaVocabulary(DGMModel(types, ())), named)

    def read(ref: str) -> dict[str, list[str]]:
        terms = {"prop_terms": {"region": ref}}
        return _misnamed(reg, m.EntityResolutionResult.model_construct(**terms))

    assert read("r.title") == read("s.region") == {}
    assert read("h.title") == {"region": ["s.region"]}


EACH = "total turnover of each customer"
TOTAL = GOOD | {"relations": []}


async def test_a_grouping_without_its_key_is_sent_back_once() -> None:
    keyed = TOTAL | {"resolved": [{"alias": "c", "prop": "id"}]}
    out, told = await _entity_run(EACH, TOTAL, keyed)
    assert "grouped by ['customers']" in str(told[1][0])
    assert [str(r) for r in out.resolved] == ["c.id"] and out.unresolved == []
    insists, told = await _entity_run(EACH, TOTAL, TOTAL)
    assert len(told) == 2 and insists.unresolved == ["customers"]


async def test_a_property_that_groups_needs_its_key_too() -> None:
    terms = TOTAL["prop_terms"] | {"region": "c.region"}  # type: ignore[operator]
    wrong = TOTAL | {"prop_terms": terms}
    out, _ = await _entity_run("total turnover by region", wrong, wrong)
    assert out.unresolved == ["region"]


@pytest.mark.parametrize(
    ("text", "change"),
    [
        ("total turnover of the customers", {}),
        (
            "total turnover by customer North",
            {
                "values": [
                    {
                        "ref": {"alias": "c", "prop": "region"},
                        "op": "=",
                        "words": "North",
                        "value": "North",
                    }
                ]
            },
        ),
        ("total turnover per sale", {"node_aliases": {"sales": "s"}}),
    ],
)
async def test_what_is_no_grouping_needs_no_key(
    text: str, change: dict[str, Any]
) -> None:
    out, told = await _entity_run(text, TOTAL | change)
    assert len(told) == 1 and out.unresolved == []


def test_the_registry_and_the_schema_are_the_same_grounding() -> None:
    with pytest.raises(InvalidRuntimeArgument, match="another schema"):
        replace(world().runtime, schema=SchemaVocabulary(schema()))
