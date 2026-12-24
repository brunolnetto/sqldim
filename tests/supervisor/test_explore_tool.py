"""``dgm_explore_from``, the contract tool (§12.3; D55; #133).

The source is a real ``dgm_query`` over the example of §5.2.2; only the
language model is scripted.  What must be suggested is read from the question
lattice, and a suggestion is run to compare it with SQL written by hand.
"""

from __future__ import annotations

import asyncio
import dataclasses
import json
import threading
from collections.abc import Iterator
from contextlib import contextmanager
from functools import cache
from types import SimpleNamespace
from typing import Any

import pytest
from pydantic_ai.messages import ModelMessage, ModelResponse, ToolCallPart
from pydantic_ai.models.function import AgentInfo, FunctionModel

from sqldim.application.ask import make_default_budget
from sqldim.application.nl_host import open_dataset
from sqldim.core.query.dgm.lattice import QuestionLattice, Skeleton
from sqldim.core.query.dgm.model import EdgeKind, EdgeType, ForeignKey, Holder
from sqldim.core.query.dgm.model import DGMModel, Reference
from sqldim.core.query.dgm.nl.supervisor._auth import Action
from sqldim.core.query.dgm.nl.supervisor._dispatch import execute_tool
from sqldim.core.query.dgm.nl.supervisor._graph import make_runtime, run_supervisor
from sqldim.core.query.dgm.nl.supervisor._schemas import ExploreFromOutput, Suggestion
from sqldim.core.query.dgm.nl.supervisor._tools import build_registry
from sqldim.core.query.dgm.nl.supervisor._tools_explore import ExploreFromTool
from sqldim.core.query.dgm.nl.supervisor._tools_lattice import SkeletonIndex
from sqldim.core.query.dgm.nl.supervisor._tools_query import ContractQueryTool
from sqldim.core.query.dgm.nl.supervisor._types import (
    CallStatus,
    Outcome,
    ToolCallRequest,
    ToolCallResult,
    ToolContext,
    ToolErrorKind,
)
from sqldim.core.query.dgm.runtime import (
    DeclaredQuestionSpace,
    Neighbourhood,
    PlanRef,
    ProposedQuestion,
    UnsupportedOperation,
)
from tests.supervisor._fakes import auth
from tests.supervisor.test_correlate_tool import GRANTS, Shop, grounded, model
from tests.supervisor.test_query_tool import context, error, script


class TwoWays(Shop):
    """The same shop where a sale also names the customer who paid for it."""

    def __init__(self) -> None:
        base = model()
        payer = ForeignKey(Holder.TARGET, ("payer_id",), Reference.ENTITY_KEY)
        paid = EdgeType("Customer", "Sale", "paid", EdgeKind.VERB, mapping=payer)
        super().__init__(
            DGMModel(
                base.node_types, (*base.edge_types, paid), base.sigma, base.sigma_kinds
            )
        )

    def setup(self) -> None:
        super().setup()
        self._con.execute("ALTER TABLE sale ADD COLUMN payer_id VARCHAR")
        self._con.execute("UPDATE sale SET payer_id = customer_id")


@cache
def ask(*refs: str, us: str = "", shop: type[Shop] = Shop) -> ToolCallResult:
    asked = ToolCallRequest(
        call_id="q",
        tool_name="dgm_query",
        arguments={"dataset": "shop", "utterance": f"{' '.join(refs)} {us}"},
        budget_fraction=1.0,
        datasets=["shop"],
        idempotency_key="k",
    )
    tool = ContractQueryTool(script(entity=grounded(*refs, us=us)).model)
    ctx = context(shop(), grants=GRANTS)
    result = asyncio.run(execute_tool(asked, {"dgm_query": tool}, ctx))
    assert result.status is CallStatus.SUCCEEDED, result.error
    return result


def revenue() -> ToolCallResult:
    return ask("Customer.id", "Sale.revenue", us="N")


def request_for(source: ToolCallResult, limit: int = 50) -> ToolCallRequest:
    return ToolCallRequest(
        call_id="e",
        tool_name="dgm_explore_from",
        arguments={"source": source.call_id, "limit": limit},
        depends_on=[source.call_id],
        budget_fraction=1.0,
        datasets=["shop"],
        idempotency_key="k",
    )


def explore(
    source: ToolCallResult,
    limit: int = 50,
    *,
    shop: Any = None,
    ctx: ToolContext | None = None,
    tool: ExploreFromTool | None = None,
) -> ToolCallResult:
    asked = request_for(source, limit)
    ctx = dataclasses.replace(
        ctx or context(shop or Shop(), grants=GRANTS),
        results={source.call_id: source},
    )
    registry = {"dgm_explore_from": tool or ExploreFromTool()}
    return asyncio.run(execute_tool(asked, registry, ctx))


def found(result: ToolCallResult) -> ExploreFromOutput:
    assert result.status is CallStatus.SUCCEEDED, result.error
    return ExploreFromOutput.model_validate(result.data)


def by_move(result: ToolCallResult) -> dict[str, Suggestion]:
    return {s.move: s for s in found(result).suggestions}


def skeleton(data: Any) -> Skeleton:
    return Skeleton.from_json(json.dumps(data))


class TestSuggestions:
    def test_they_are_the_neighbours_of_the_question_in_the_lattice(self) -> None:
        out = found(explore(revenue()))
        lattice = QuestionLattice(model(), max_anchors=4, max_hops=2)
        source = skeleton(revenue().data["question"]["skeleton"])
        valid = {q.question_key: q.skeleton for q in lattice.neighbours(source)}
        given = {s.question_key: skeleton(s.skeleton) for s in out.suggestions}
        assert given.items() <= valid.items()
        assert len(given) == len(out.suggestions) > 0
        assert len(given) + out.not_offered == len(valid)
        assert out.complete and out.source_key == revenue().data["question_key"]

    def test_each_kind_of_move_is_named(self) -> None:
        moves = by_move(explore(revenue()))
        for move in (
            "compute the average Sale revenue instead of the total Sale revenue",
            "group by Customer region instead of Customer id",
            "remove the filter Customer.region = 'N'",
            "add a filter on Sale.channel =",
        ):
            assert move in moves
        # Who buys also pays there, so the two routes give one answer.
        source = ask("Customer.id", "Sale.revenue", shop=TwoWays)
        other = by_move(explore(source, shop=TwoWays()))
        assert (
            "go through Customer paid Sale instead of Customer placed Sale" in other
            or "go through Customer placed Sale instead of Customer paid Sale" in other
        )

    def test_the_cheapest_come_first_and_the_open_ones_last(self) -> None:
        got = [
            (s.cost_estimate is None, s.cost_estimate or 0.0, s.question_key)
            for s in found(explore(revenue())).suggestions
        ]
        assert got == sorted(got)
        assert not got[0][0] and got[-1][0]

    def test_no_value_is_supplied_for_a_new_filter(self) -> None:
        for s in found(explore(revenue())).suggestions:
            empty = [name for name, value in s.parameters.items() if value is None]
            assert empty == s.needs and len(empty) <= 1
            assert (s.cost_estimate is None) == bool(s.needs)
            assert s.move.startswith("add a filter on ") == bool(s.needs)
            if s.needs:
                assert "only you can state" in s.reason
            if "remove the filter" not in s.move:
                assert s.parameters["Customer.region ="] == "N"

    def test_the_same_question_gives_the_same_list(self) -> None:
        assert explore(revenue()).data == explore(revenue()).data

    def test_a_suggestion_is_a_question_that_can_be_run(self) -> None:
        move = "compute the average Sale revenue instead of the total Sale revenue"
        s = by_move(explore(revenue()))[move]
        who = auth(GRANTS)
        budget = make_default_budget()
        with open_dataset(Shop(), dataset="shop", auth=who, budget=budget) as opened:
            rt = opened.runtime
            region = s.parameters["Customer.region ="]
            question = rt.recommender.with_parameter(
                {"skeleton": s.skeleton, "parameters": s.parameters},
                "Customer.region =",
                region,
            )
            node = rt.query_dag.make_from_spec(question.spec)
            ref = PlanRef(rt.query_dag.question_key(node))
            text = rt.query_dag.plan_for(ref).query_text
        shop = Shop()
        shop.setup()
        rows = shop.get_connection().execute(text).fetchall()
        shop.teardown()
        assert sorted(rows) == [("C1", 150.0), ("C2", 60.0)]


class TestLimit:
    def test_a_cut_list_says_so(self) -> None:
        whole, cut = found(explore(revenue())), found(explore(revenue(), 3))
        assert cut.suggestions == whole.suggestions[:3]
        assert not cut.complete and cut.not_offered == whole.not_offered

    def test_an_exact_limit_is_complete(self) -> None:
        n = len(found(explore(revenue())).suggestions)
        assert found(explore(revenue(), n)).complete
        assert not found(explore(revenue(), n - 1)).complete


def pretending(neighbourhood: Neighbourhood) -> ExploreFromTool:
    """The tool over a real dataset whose question has *neighbourhood*.

    Every question of this model has some valid neighbour, because a path
    always admits a temporal atom, so these two ends need a stand-in.
    """

    @contextmanager
    def opening(*args: Any, **kwargs: Any) -> Iterator[Any]:
        with open_dataset(*args, **kwargs) as opened:
            real = opened.runtime.recommender

            def answer(point: Any) -> Neighbourhood:
                return dataclasses.replace(
                    neighbourhood, source=real.explore(point).source
                )

            runtime = SimpleNamespace(
                recommender=SimpleNamespace(explore=answer),
                query_dag=opened.runtime.query_dag,
            )
            yield SimpleNamespace(runtime=runtime)

    return ExploreFromTool(open_dataset=opening)


NOTHING = Neighbourhood(ProposedQuestion({}, ""), (), 0)


class TestNothingToOffer:
    def test_no_valid_neighbour_is_an_empty_success(self) -> None:
        result = explore(revenue(), tool=pretending(NOTHING))
        out = found(result)
        assert (out.suggestions, out.complete, out.not_offered) == ([], True, 0)

    def test_neighbours_without_a_plan_are_not_reported_as_none(self) -> None:
        tool = pretending(dataclasses.replace(NOTHING, not_offered=4))
        result = explore(revenue(), tool=tool)
        kind, message = error(result)
        assert kind is ToolErrorKind.UNSUPPORTED and "4 valid neighbours" in message


class TestScope:
    def test_no_query_runs_and_the_dataset_is_closed(self) -> None:
        shop = Shop()
        result = explore(revenue(), shop=shop)
        cost = result.cost_actual
        assert found(result) and cost.cpu_ops == cost.io_ops == 0
        with pytest.raises(Exception, match="closed"):
            shop.get_connection().execute("SELECT 1")

    def test_the_deadline_ends_the_call_and_the_dataset_is_still_closed(self) -> None:
        release, closed = threading.Event(), threading.Event()

        def endless(_point: Any) -> Neighbourhood:
            release.wait(30)
            raise RuntimeError("the call has already ended")

        @contextmanager
        def opening(*_args: Any, **_kwargs: Any) -> Iterator[Any]:
            recommender = SimpleNamespace(explore=endless)
            try:
                yield SimpleNamespace(runtime=SimpleNamespace(recommender=recommender))
            finally:
                closed.set()

        async def call() -> ToolCallResult:
            tool = ExploreFromTool(open_dataset=opening)
            asked = request_for(revenue())
            ctx = dataclasses.replace(
                context(Shop(), grants=GRANTS, seconds=0.5), results={"q": revenue()}
            )
            result = await execute_tool(asked, {"dgm_explore_from": tool}, ctx)
            release.set()  # the loop was free to end the call before this
            return result

        result = asyncio.run(call())
        assert error(result)[0] is ToolErrorKind.TIMEOUT
        assert closed.wait(10)

    def test_an_answer_that_is_still_a_job_can_be_explored(self) -> None:
        job = {"decision": "ASYNC", "rows": None, "job": {"job_id": "j"}}
        waiting = revenue().model_copy(update={"data": {**revenue().data, **job}})
        assert explore(waiting).data == explore(revenue()).data

    def test_a_dataset_without_a_grant(self) -> None:
        ctx = context(Shop(), grants={"sales": {Action.READ}})
        kind, _ = error(explore(revenue(), ctx=ctx))
        assert kind is ToolErrorKind.UNAUTHORIZED

    def test_a_result_that_holds_no_question(self) -> None:
        bare = revenue().model_copy(
            update={"data": {**revenue().data, "question": None}}
        )
        assert error(explore(bare))[0] is ToolErrorKind.INVALID_ARGUMENTS

    def test_a_question_the_model_no_longer_gives(self) -> None:
        old = {**revenue().data, "question_key": "0" * 64}
        kind, message = error(explore(revenue().model_copy(update={"data": old})))
        assert kind is ToolErrorKind.TOOL_FAILURE and "no longer gives" in message

    def test_a_declared_space_has_no_moves(self) -> None:
        with pytest.raises(UnsupportedOperation):
            DeclaredQuestionSpace().neighbourhood({})


class TestRegistration:
    def test_it_is_available_with_dgm_query(self) -> None:
        tool = build_registry()["dgm_explore_from"]
        assert not tool.capability_schema.available
        tool = build_registry(model=script().model)["dgm_explore_from"]
        assert isinstance(tool, ExploreFromTool) and tool.capability_schema.available

    def test_a_suggested_key_can_be_looked_up(self) -> None:
        index = SkeletonIndex()
        tools = build_registry(model=script().model, skeletons=index)
        tool = tools["dgm_explore_from"]
        assert isinstance(tool, ExploreFromTool)
        for s in found(explore(revenue(), 5, tool=tool)).suggestions:
            assert index.get(s.question_key) == skeleton(s.skeleton)


def planning() -> FunctionModel:
    agents = script(entity=grounded("Customer.id", "Sale.revenue"))

    async def reply(messages: list[ModelMessage], info: AgentInfo) -> ModelResponse:
        tool = info.output_tools[0]
        if "steps" not in tool.parameters_json_schema["properties"]:
            return await agents._reply(messages, info)
        steps = [
            {
                "call_id": "sold",
                "tool_name": "dgm_query",
                "arguments": {"dataset": "shop", "utterance": "revenue by customer"},
                "budget_fraction": 0.5,
            },
            {
                "call_id": "next",
                "tool_name": "dgm_explore_from",
                "arguments": {"source": "sold", "limit": 4},
                "depends_on": ["sold"],
                "budget_fraction": 0.5,
            },
        ]
        plan = {"steps": steps, "confidence": 0.9, "reasoning": "ask, then explore"}
        return ModelResponse(parts=[ToolCallPart(tool.name, plan)])

    return FunctionModel(reply)


class TestSupervisor:
    def test_a_run_explores_from_an_earlier_answer(self) -> None:
        runtime = make_runtime(
            auth(GRANTS),
            lambda _dataset: Shop(),
            make_default_budget(),
            model=planning(),
        )
        state = run_supervisor("revenue, and what next?", runtime, thread_id="t")
        assert state.outcome is Outcome.COMPLETE, state.results
        out = found(state.results["next"])
        assert len(out.suggestions) == 4 and not out.complete
        assert state.synthesis is not None
        for s in out.suggestions:
            assert f"Next: {s.question}" in state.synthesis
